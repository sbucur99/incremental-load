"""
Watermark-based incremental load into a Delta Lake table with an idempotent MERGE.

Tables (all Delta, under LAKE_DIR):
  source/orders        simulated OLTP source. Every change lands as a new row version.
                       updated_at  = business change time (can arrive late / out of order)
                       ingested_at = system time the row version landed (monotonic, set by source)
  silver/orders        target, one row per order_id (latest version wins)
  control/watermarks   append-only run log; current watermark = max(watermark) of SUCCESS runs

Key rules:
  - Watermark tracks ingested_at, NOT updated_at, so late business events are still picked up.
  - Upper bound is frozen at the start of the run, so rows landing mid-run go to the next run.
  - A small lookback overlap re-reads the last few minutes; safe because the MERGE is idempotent.
  - The watermark row is written only AFTER the MERGE commits. A failed run leaves it untouched.
  - MERGE only overwrites a target row with a strictly newer updated_at, so stale/out-of-order
    versions and reruns change nothing. Backfill mode may also rewrite the same version when the
    corrected values differ, but never goes backwards and never rewrites identical rows.
"""
import os
import uuid
from datetime import datetime, timedelta

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

LAKE_DIR = os.environ.get("LAKE_DIR", "./lake")
SOURCE = f"{LAKE_DIR}/source/orders"
TARGET = f"{LAKE_DIR}/silver/orders"
CONTROL = f"{LAKE_DIR}/control/watermarks"

JOB = "orders_incremental"
LOOKBACK = timedelta(minutes=10)
EPOCH = datetime(1900, 1, 1)

SOURCE_SCHEMA = pa.schema([
    ("order_id", pa.int64()),
    ("customer_id", pa.int64()),
    ("amount_cents", pa.int64()),
    ("status", pa.string()),
    ("updated_at", pa.timestamp("us")),
    ("ingested_at", pa.timestamp("us")),
])

TARGET_SCHEMA = pa.schema([
    ("order_id", pa.int64()),
    ("customer_id", pa.int64()),
    ("amount_usd", pa.float64()),
    ("status", pa.string()),
    ("updated_at", pa.timestamp("us")),
    ("ingested_at", pa.timestamp("us")),
    ("_run_id", pa.string()),
])

CONTROL_SCHEMA = pa.schema([
    ("job_name", pa.string()),
    ("run_id", pa.string()),
    ("mode", pa.string()),
    ("window_start", pa.timestamp("us")),
    ("window_end", pa.timestamp("us")),
    ("watermark", pa.timestamp("us")),
    ("rows_extracted", pa.int64()),
    ("rows_inserted", pa.int64()),
    ("rows_updated", pa.int64()),
    ("target_version", pa.int64()),
    ("status", pa.string()),
    ("committed_at", pa.timestamp("us")),
])


def init_tables():
    for path, schema in [(SOURCE, SOURCE_SCHEMA), (TARGET, TARGET_SCHEMA), (CONTROL, CONTROL_SCHEMA)]:
        if not DeltaTable.is_deltatable(path):
            write_deltalake(path, schema.empty_table(), mode="overwrite")


def land_source_rows(rows, ingested_at):
    """Simulates the source system committing row versions at a given system time."""
    df = pd.DataFrame(rows)
    df["ingested_at"] = pd.Timestamp(ingested_at)
    df["updated_at"] = pd.to_datetime(df["updated_at"])
    write_deltalake(SOURCE, pa.Table.from_pandas(df, schema=SOURCE_SCHEMA, preserve_index=False), mode="append")


def get_watermark(job=JOB):
    log = DeltaTable(CONTROL).to_pandas()
    ok = log[(log.job_name == job) & (log.status == "SUCCESS")]
    return ok.watermark.max().to_pydatetime() if len(ok) else EPOCH


def transform(df, transform_version="v2"):
    out = df.copy()
    # v1 had a bug: divided cents by 1000. v2 is the fix.
    out["amount_usd"] = out.amount_cents / (1000.0 if transform_version == "v1" else 100.0)
    return out.drop(columns=["amount_cents"])


def run(mode="incremental", window_start=None, window_end=None, transform_version="v2", fail_before_commit=False):
    """
    mode='incremental': window = (watermark - LOOKBACK, max(source.ingested_at)] ; advances watermark.
    mode='backfill'   : window = [window_start, window_end) on ingested_at ; never moves the
                        incremental watermark, logged under its own job name for audit.
    """
    run_id = uuid.uuid4().hex[:8]
    src = DeltaTable(SOURCE).to_pandas()

    # 1. Work out the window. Upper bound frozen now so late landings go to the next run.
    if mode == "incremental":
        wm = get_watermark()
        high = src.ingested_at.max().to_pydatetime() if len(src) else wm
        lo = wm - LOOKBACK if wm > EPOCH else EPOCH
        batch = src[(src.ingested_at > lo) & (src.ingested_at <= high)]
        job, new_wm = JOB, max(high, wm)
    else:
        lo, high = window_start, window_end
        batch = src[(src.ingested_at >= lo) & (src.ingested_at < high)]
        job, new_wm = f"{JOB}_backfill", high

    # 2. Dedupe inside the batch: keep the latest version per key.
    batch = (batch.sort_values(["order_id", "updated_at", "ingested_at"])
                  .drop_duplicates("order_id", keep="last"))
    staged = transform(batch, transform_version)
    staged["_run_id"] = run_id

    # 3. MERGE. Only strictly newer versions overwrite. Backfill may also rewrite the SAME version,
    #    but only when the recomputed values differ (so a backfill rerun is a true no-op).
    guard = "s.updated_at > t.updated_at"
    if mode == "backfill":
        guard += (" OR (s.updated_at = t.updated_at AND (s.amount_usd <> t.amount_usd"
                  " OR s.status <> t.status OR s.customer_id <> t.customer_id))")
    metrics = {"num_target_rows_inserted": 0, "num_target_rows_updated": 0}
    if len(staged):
        metrics = (
            DeltaTable(TARGET)
            .merge(source=pa.Table.from_pandas(staged, schema=TARGET_SCHEMA, preserve_index=False),
                   predicate="t.order_id = s.order_id", source_alias="s", target_alias="t")
            .when_matched_update_all(predicate=guard)
            .when_not_matched_insert_all()
            .execute()
        )

    if fail_before_commit:
        raise RuntimeError(f"[{run_id}] simulated crash after MERGE, before watermark commit")

    # 4. Commit the watermark only after the MERGE succeeded.
    log_row = pd.DataFrame([{
        "job_name": job, "run_id": run_id, "mode": mode,
        "window_start": pd.Timestamp(lo), "window_end": pd.Timestamp(high),
        "watermark": pd.Timestamp(new_wm),
        "rows_extracted": len(staged),
        "rows_inserted": metrics["num_target_rows_inserted"],
        "rows_updated": metrics["num_target_rows_updated"],
        "target_version": DeltaTable(TARGET).version(),
        "status": "SUCCESS", "committed_at": pd.Timestamp(datetime.utcnow()),
    }])
    write_deltalake(CONTROL, pa.Table.from_pandas(log_row, schema=CONTROL_SCHEMA, preserve_index=False), mode="append")
    return log_row.iloc[0].to_dict()
