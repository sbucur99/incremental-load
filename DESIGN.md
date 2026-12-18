# Design note: safe incremental load (watermark + Delta MERGE)

**Goal:** load changed `orders` rows into `silver.orders` so that any run can be repeated, recovered or backfilled without duplicating or losing data.

## How it works
1. **Window.** Read the last *committed* watermark from `control.watermarks`. Freeze the upper bound at `max(source.ingested_at)` when the run starts. Extract `ingested_at > watermark - 10 min AND ingested_at <= upper`.
2. **Watermark column = `ingested_at`, not `updated_at`.** `ingested_at` is assigned by the source system when a row version lands, so it only moves forward. `updated_at` is business time and arrives late or out of order. In the evidence, extracting on `updated_at` would have silently missed late order 7.
3. **Lookback overlap (10 min).** This re-reads rows from transactions that were still in flight or affected by clock skew at the last cut-off. The overlap is free because step 5 is idempotent.
4. **Dedupe in batch.** Keep the latest version per `order_id` (by `updated_at`, then `ingested_at`).
5. **MERGE on `order_id`.** Insert new keys. Update a matched row only if `s.updated_at > t.updated_at`. Reruns, overlaps and stale out-of-order versions therefore change nothing, and no new Delta version is written.
6. **Commit the watermark last.** The watermark is appended to an append-only control table only after the MERGE succeeds. If the job crashes after the MERGE, the watermark does not move. The next run re-reads the same rows, and the MERGE turns them into no-ops (shown in evidence §4).

Equivalent Spark SQL / Databricks:
```sql
MERGE INTO silver.orders t USING staged s ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

## Evidence summary (`run_evidence.md`)
| Requirement | Result |
|---|---|
| Same day run 3× (incremental, incremental, explicit window) | 5 rows, same hash, same Delta version |
| Updated record (order 2) | NEW → SHIPPED |
| Late-arriving record (order 7, business time before the watermark) | inserted |
| Stale out-of-order version (order 3) | ignored |
| Crash after MERGE | watermark unchanged; rerun updated 0 rows, no duplicates |
| Target vs full recompute from source | match after every phase |

## Backfill plan: 3 bad days (Dec 4–6, amounts 10× too small from a transform bug)
1. **Freeze and fix.** Deploy the corrected transform first, so new incremental runs are already correct (Dec 7 ran on v2).
2. **Scope.** The bad rows are the versions *ingested* on Dec 4–6, so select by `ingested_at` in `[day, day+1)`.
3. **Run per day, oldest first**, through the same code path in `mode="backfill"`. The MERGE may rewrite the *same* version when the recomputed values differ, but never an older one. Order 9 had been updated again on Dec 7, so its Dec 4 backfill was rejected and the newer data survived.
4. **Do not touch the incremental watermark.** Backfill runs log under `orders_incremental_backfill` for audit only.
5. **Verify.** Reconcile against a full recompute (matched), and rerun the backfill to prove it is a no-op (same hash and version).
6. **Rollback.** Note the target version before starting. If the backfill goes wrong, `RESTORE` to that version (Delta time travel).

## CDC vs watermark extraction
| | Watermark (this build) | Change data capture (log-based, e.g. Debezium, Delta CDF, DMS) |
|---|---|---|
| Captures | Current state of changed rows at read time | Every change event, in commit order |
| Hard deletes | **Missed.** Needs soft deletes or a periodic full key diff | Captured as delete events |
| Intermediate updates | Collapsed (only latest seen) | All kept; can build SCD2 / history |
| Source requirements | A reliable, monotonic change column + index | Access to the DB log (binlog/WAL), connector infrastructure |
| Source load | A query per run (cheap with an index) | Low; reads the log, not the tables |
| Late data risk | Depends on the column. `updated_at` set by the app can lag; mitigate with system ingest time + lookback | Ordered by log position (LSN), so none |
| Ops complexity | Low: one SQL query plus a state table | Higher: connector, schema evolution, offsets, replay |
| Idempotency | Needs MERGE with a version guard | Same requirement; dedupe on (key, LSN) |

**Choice:** use watermarks when the source has a trustworthy system change column, deletes are soft and only current state is needed. Use CDC when hard deletes, full change history or low latency matter.
