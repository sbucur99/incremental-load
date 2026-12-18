"""
Runs every scenario the assignment asks for and writes run_evidence.md.
  python demo.py      (wipes ./lake first so the run is reproducible)
"""
import hashlib
import shutil
import warnings

warnings.filterwarnings("ignore")
from datetime import datetime

import pandas as pd
from deltalake import DeltaTable

import incremental_load as il

OUT = []


def log(s=""):
    print(s)
    OUT.append(s)


def snapshot(label):
    t = DeltaTable(il.TARGET).to_pandas().sort_values("order_id").reset_index(drop=True)
    h = hashlib.sha256(pd.util.hash_pandas_object(t, index=False).values.tobytes()).hexdigest()[:16]
    s = {"label": label, "rows": len(t), "distinct_keys": t.order_id.nunique(),
         "content_hash": h, "delta_version": DeltaTable(il.TARGET).version(),
         "watermark": str(il.get_watermark())}
    return s


def show_snap(s):
    log(f"| {s['label']} | {s['rows']} | {s['distinct_keys']} | `{s['content_hash']}` | {s['delta_version']} | {s['watermark']} |")


def snap_header():
    log("| point | rows | distinct keys | content hash | delta version | watermark |")
    log("|---|---|---|---|---|---|")


def show_run(r):
    log(f"- run `{r['run_id']}` ({r['mode']}): window " + ("[" if r['mode'] == "backfill" else "(") + f"{r['window_start']}, {r['window_end']}" + (")" if r['mode'] == "backfill" else "]") + ", "
        f"extracted={r['rows_extracted']}, inserted={r['rows_inserted']}, updated={r['rows_updated']}, "
        f"watermark -> {r['watermark']}")


def table(df):
    log("```")
    log(df.to_string(index=False))
    log("```")


def target(ids=None):
    t = DeltaTable(il.TARGET).to_pandas().sort_values("order_id")
    return t[t.order_id.isin(ids)] if ids else t


def reconcile(label):
    """Target must equal: latest version per key across ALL source rows, correct (v2) transform."""
    src = DeltaTable(il.SOURCE).to_pandas()
    exp = (src.sort_values(["order_id", "updated_at", "ingested_at"])
              .drop_duplicates("order_id", keep="last"))
    exp = il.transform(exp, "v2").sort_values("order_id").reset_index(drop=True)
    got = target().drop(columns="_run_id").reset_index(drop=True)[exp.columns]
    diff = exp.compare(got) if exp.shape == got.shape else "shape mismatch"
    ok = isinstance(diff, pd.DataFrame) and diff.empty
    log(f"**Reconciliation ({label}):** target vs full recompute from source -> "
        f"{'MATCH' if ok else 'MISMATCH'} ({len(got)} rows, {got.order_id.duplicated().sum()} duplicate keys)")
    if not ok:
        log(f"```\n{diff}\n```")
    return ok


def D(day, hh=9, mm=0):
    return datetime(2026, 12, day, hh, mm)


def o(oid, cust, cents, status, upd):
    return dict(order_id=oid, customer_id=cust, amount_cents=cents, status=status, updated_at=upd)


shutil.rmtree(il.LAKE_DIR, ignore_errors=True)
il.init_tables()
log("# Run evidence: watermark incremental load + Delta MERGE")
log(f"Generated {datetime.now():%Y-%m-%d %H:%M} by `python demo.py`. Engine: delta-rs (deltalake) "
    f"{__import__('deltalake').__version__}. Lookback overlap: {il.LOOKBACK}.")

# ---------------------------------------------------------------- Day 1
log("\n## 1. Day 1 initial load (watermark extract + MERGE)")
il.land_source_rows([
    o(1, 100, 2500, "NEW", D(1, 9)), o(2, 101, 4000, "NEW", D(1, 10)),
    o(3, 102, 1500, "NEW", D(1, 11)), o(4, 103, 9900, "NEW", D(1, 12)),
    o(5, 104, 300, "NEW", D(1, 13)),
], ingested_at=D(1, 23))
show_run(il.run())
table(target().drop(columns="_run_id"))

# ---------------------------------------------------------------- Idempotency
log("\n## 2. Idempotency: run the same day twice")
snap_header()
s1 = snapshot("after day-1 run #1")
show_snap(s1)
r2 = il.run()
s2 = snapshot("after day-1 run #2 (incremental rerun)")
show_snap(s2)
r3 = il.run(mode="backfill", window_start=D(1, 0), window_end=D(2, 0))
s3 = snapshot("after day-1 run #3 (explicit window rerun, backfill mode)")
show_snap(s3)
log("")
show_run(r2)
show_run(r3)
same = s1["rows"] == s2["rows"] == s3["rows"] and s1["content_hash"] == s2["content_hash"] == s3["content_hash"]
log(f"\n**Result:** row count, content hash (all columns incl. `_run_id`) and Delta version identical across "
    f"all three runs -> {'PASS' if same and s1['delta_version'] == s3['delta_version'] else 'FAIL'}. "
    f"Run #2 re-read the 10-minute lookback overlap ({r2['rows_extracted']} rows) and matched them; run #3 "
    f"re-read the whole day ({r3['rows_extracted']} rows). Both updated {r2['rows_updated'] + r3['rows_updated']} rows, "
    "so no new table version was written.")

# ---------------------------------------------------------------- Late / updated data
log("\n## 3. Day 2: updated record, late-arriving record, stale out-of-order record")
il.land_source_rows([
    o(2, 101, 4000, "SHIPPED", D(2, 10)),    # normal update to existing order
    o(6, 105, 7000, "NEW", D(2, 11)),        # brand new order
    o(7, 106, 1200, "NEW", D(1, 8)),         # LATE: business time is day 1, landed on day 2
    o(3, 102, 1499, "NEW", D(1, 10, 30)),    # STALE: older than the day-1 version already loaded (11:00)
], ingested_at=D(2, 23))

wm_before = il.get_watermark()
src = DeltaTable(il.SOURCE).to_pandas()
naive = src[src.updated_at > wm_before]   # what a watermark on business time would have extracted
log(f"Watermark before run: {wm_before}. A naive extract on `updated_at > watermark` would return "
    f"order_ids {sorted(naive.order_id.tolist())} and silently **miss order 7** (updated_at {D(1, 8)}).")
log("Extracting on `ingested_at` instead:")
show_run(il.run())
table(target([2, 3, 6, 7]).drop(columns="_run_id"))
log("- order 2: status updated NEW -> SHIPPED (newer updated_at wins)")
log("- order 7: late-arriving row inserted even though its business time is before the watermark")
log("- order 3: stale version (10:30) ignored; target keeps the 11:00 version with 1500 cents")
reconcile("after day 2")

# ---------------------------------------------------------------- Failure safety
log("\n## 4. Watermark saved only after success: crash between MERGE and watermark commit")
il.land_source_rows([o(8, 107, 5600, "NEW", D(3, 9)), o(1, 100, 2500, "CANCELLED", D(3, 10))], ingested_at=D(3, 23))
wm0 = il.get_watermark()
try:
    il.run(fail_before_commit=True)
except RuntimeError as e:
    log(f"- run raised: `{e}`")
wm1 = il.get_watermark()
log(f"- watermark before {wm0}, after failed run {wm1} -> {'unchanged (PASS)' if wm0 == wm1 else 'MOVED (FAIL)'}")
snap_header()
sa = snapshot("after failed run (MERGE had committed)")
show_snap(sa)
r = il.run()
sb = snapshot("after recovery rerun")
show_snap(sb)
log("")
show_run(r)
log(f"\n**Result:** recovery rerun re-extracted the same rows and updated {r['rows_updated']}, inserted "
    f"{r['rows_inserted']}; content hash {'unchanged' if sa['content_hash'] == sb['content_hash'] else 'changed'}, "
    f"no duplicates, watermark now advanced to {il.get_watermark()}.")
reconcile("after recovery")

# ---------------------------------------------------------------- Bad days + backfill
log("\n## 5. Three bad days (Dec 4-6) loaded with buggy transform v1, then backfilled")
il.land_source_rows([o(9, 108, 10000, "NEW", D(4, 9)), o(10, 109, 2000, "NEW", D(4, 10))], ingested_at=D(4, 23))
il.run(transform_version="v1")
il.land_source_rows([o(11, 110, 3300, "NEW", D(5, 9)), o(6, 105, 7000, "SHIPPED", D(5, 10))], ingested_at=D(5, 23))
il.run(transform_version="v1")
il.land_source_rows([o(12, 111, 800, "NEW", D(6, 9))], ingested_at=D(6, 23))
il.run(transform_version="v1")
log("Target after the bad days (amounts 10x too small):")
table(target([6, 9, 10, 11, 12]).drop(columns="_run_id"))
reconcile("before backfill, expected to fail")

log("\nBug fixed and deployed. Day 7 runs on v2 and also updates order 9, which was first loaded on a bad day:")
il.land_source_rows([o(9, 108, 10000, "SHIPPED", D(7, 9)), o(13, 112, 4100, "NEW", D(7, 10))], ingested_at=D(7, 23))
show_run(il.run())
wm_pre_backfill = il.get_watermark()

log("\nBackfill Dec 4, 5, 6 one day at a time (oldest first), MERGE in backfill mode (rewrite same version only if values differ):")
for d in (4, 5, 6):
    show_run(il.run(mode="backfill", window_start=D(d, 0), window_end=D(d + 1, 0)))
table(target([6, 9, 10, 11, 12, 13]).drop(columns="_run_id"))
log(f"- incremental watermark before/after backfill: {wm_pre_backfill} / {il.get_watermark()} "
    f"-> {'unchanged (PASS)' if wm_pre_backfill == il.get_watermark() else 'MOVED (FAIL)'}")
log("- order 9 keeps its newer day-7 version (SHIPPED); the backfill of its day-4 version was rejected by the guard")
reconcile("after backfill")

log("\nRerun the whole backfill a second time (idempotency of the backfill itself):")
snap_header()
show_snap(x := snapshot("after backfill pass 1"))
for d in (4, 5, 6):
    il.run(mode="backfill", window_start=D(d, 0), window_end=D(d + 1, 0))
show_snap(y := snapshot("after backfill pass 2"))
log(f"\n**Result:** {'identical (PASS)' if x['content_hash'] == y['content_hash'] and x['rows'] == y['rows'] else 'DIFFERENT (FAIL)'}")

# ---------------------------------------------------------------- Audit
log("\n## 6. Control table (watermark log) and Delta history")
ctl = DeltaTable(il.CONTROL).to_pandas().sort_values("committed_at")
table(ctl[["job_name", "run_id", "mode", "watermark", "rows_extracted", "rows_inserted", "rows_updated", "target_version"]])
log("The crashed run has no row: the watermark log only ever contains committed runs.")
h = pd.DataFrame(DeltaTable(il.TARGET).history())[["version", "operation"]].sort_values("version")
log(f"\nTarget Delta history: {len(h)} commits ({', '.join(h.operation.value_counts().index)}). "
    "Any bad backfill can be undone with `DeltaTable(TARGET).restore(<version>)`.")

open("run_evidence.md", "w").write("\n".join(OUT) + "\n")
