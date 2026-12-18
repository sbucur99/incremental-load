"""
Runs the SQL version of the same scenarios on DuckDB (local file sql_lake.duckdb).
  python -m pip install duckdb
  python sql/run_sql_demo.py
Python only lands source rows, sets variables and calls the .sql scripts; all pipeline logic is SQL.
"""
import os
from pathlib import Path

import duckdb

HERE = Path(__file__).parent
DB = HERE / "sql_lake.duckdb"
if DB.exists():
    os.remove(DB)
con = duckdb.connect(str(DB))
sql = {name: (HERE / name).read_text() for name in
       ["01_setup.sql", "02_incremental_load.sql", "03_backfill.sql", "04_checks.sql"]}
snapshot_sql, reconcile_sql = sql["04_checks.sql"].split(";\n\n-- Reconciliation")
reconcile_sql = "-- Reconciliation" + reconcile_sql


def land(day, rows):
    for oid, cust, cents, status, upd in rows:
        con.execute("INSERT INTO source_orders VALUES (?, ?, ?, ?, ?, ?)",
                    [oid, cust, cents, status, f"2026-12-{upd}", f"2026-12-{day:02d} 23:00:00"])


def run_incremental(divisor=100, fail=False):
    con.execute(f"SET VARIABLE cents_divisor = {divisor}.0; SET VARIABLE fail = {str(fail).lower()};")
    con.execute(sql["02_incremental_load.sql"])


def backfill(day):
    con.execute(f"SET VARIABLE window_start = TIMESTAMP '2026-12-{day:02d}';"
                f"SET VARIABLE window_end = TIMESTAMP '2026-12-{day + 1:02d}';")
    con.execute(sql["03_backfill.sql"])


def snap(label):
    r = con.execute(snapshot_sql).fetchall()[0]
    print(f"  {label:<42} rows={r[0]} keys={r[1]} hash={r[2]} watermark={r[3]}")
    return r


def reconcile(label):
    bad = con.execute(reconcile_sql).fetchall()
    print(f"  reconciliation {label}: {'MATCH' if not bad else f'MISMATCH ({len(bad)} rows)'}")


def show(ids):
    print(con.sql(f"SELECT * FROM silver_orders WHERE order_id IN ({','.join(map(str, ids))}) ORDER BY order_id"))


con.execute(sql["01_setup.sql"])

print("\n1-2. Day 1 load, then the same day run twice more")
land(1, [(1, 100, 2500, "NEW", "01 09:00"), (2, 101, 4000, "NEW", "01 10:00"), (3, 102, 1500, "NEW", "01 11:00"),
         (4, 103, 9900, "NEW", "01 12:00"), (5, 104, 300, "NEW", "01 13:00")])
run_incremental(); a = snap("after run #1")
run_incremental(); b = snap("after run #2 (rerun)")
backfill(1);       c = snap("after run #3 (explicit day-1 window)")
print("  idempotent:", "PASS" if a[:3] == b[:3] == c[:3] else "FAIL")

print("\n3. Day 2: update (2), late arrival (7, business time day 1), stale version (3)")
land(2, [(2, 101, 4000, "SHIPPED", "02 10:00"), (6, 105, 7000, "NEW", "02 11:00"),
         (7, 106, 1200, "NEW", "01 08:00"), (3, 102, 1499, "NEW", "01 10:30")])
run_incremental()
show([2, 3, 6, 7])
reconcile("after day 2")

print("\n4. Crash after MERGE, before watermark (whole transaction rolls back)")
land(3, [(8, 107, 5600, "NEW", "03 09:00"), (1, 100, 2500, "CANCELLED", "03 10:00")])
before = snap("before failed run")
try:
    run_incremental(fail=True)
except duckdb.Error as e:
    con.execute("ROLLBACK")
    print(f"  run failed: {str(e).splitlines()[0]}")
after = snap("after failed run")
print("  MERGE and watermark both rolled back:", "PASS" if before == after else "FAIL")
run_incremental(); snap("after recovery rerun")
reconcile("after recovery")

print("\n5. Bad days Dec 4-6 (amounts /1000), fix deployed Dec 7, then backfill")
land(4, [(9, 108, 10000, "NEW", "04 09:00"), (10, 109, 2000, "NEW", "04 10:00")]); run_incremental(divisor=1000)
land(5, [(11, 110, 3300, "NEW", "05 09:00"), (6, 105, 7000, "SHIPPED", "05 10:00")]); run_incremental(divisor=1000)
land(6, [(12, 111, 800, "NEW", "06 09:00")]); run_incremental(divisor=1000)
reconcile("before backfill (expected MISMATCH)")
land(7, [(9, 108, 10000, "SHIPPED", "07 09:00"), (13, 112, 4100, "NEW", "07 10:00")]); run_incremental()
wm = snap("before backfill")[3]
for d in (4, 5, 6):
    backfill(d)
x = snap("after backfill pass 1")
show([6, 9, 10, 11, 12, 13])
reconcile("after backfill")
print("  incremental watermark unchanged:", "PASS" if x[3] == wm else "FAIL")
for d in (4, 5, 6):
    backfill(d)
y = snap("after backfill pass 2")
print("  backfill rerun identical:", "PASS" if x == y else "FAIL")

print("\n6. Watermark log")
print(con.sql("SELECT job_name, window_start, window_end, watermark, rows_extracted FROM ctl_watermarks ORDER BY committed_at"))
