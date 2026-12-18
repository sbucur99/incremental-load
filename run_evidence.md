# Run evidence: watermark incremental load + Delta MERGE
Generated 2026-12-18 12:06 by `python demo.py`. Engine: delta-rs (deltalake) 1.7.0. Lookback overlap: 0:10:00.

## 1. Day 1 initial load (watermark extract + MERGE)
- run `51c48f12` (incremental): window (1900-01-01 00:00:00, 2026-12-01 23:00:00], extracted=5, inserted=5, updated=0, watermark -> 2026-12-01 23:00:00
```
 order_id  customer_id  amount_usd status          updated_at         ingested_at
        1          100        25.0    NEW 2026-12-01 09:00:00 2026-12-01 23:00:00
        2          101        40.0    NEW 2026-12-01 10:00:00 2026-12-01 23:00:00
        3          102        15.0    NEW 2026-12-01 11:00:00 2026-12-01 23:00:00
        4          103        99.0    NEW 2026-12-01 12:00:00 2026-12-01 23:00:00
        5          104         3.0    NEW 2026-12-01 13:00:00 2026-12-01 23:00:00
```

## 2. Idempotency: run the same day twice
| point | rows | distinct keys | content hash | delta version | watermark |
|---|---|---|---|---|---|
| after day-1 run #1 | 5 | 5 | `9fc9a4a50b51f2a9` | 1 | 2026-12-01 23:00:00 |
| after day-1 run #2 (incremental rerun) | 5 | 5 | `9fc9a4a50b51f2a9` | 1 | 2026-12-01 23:00:00 |
| after day-1 run #3 (explicit window rerun, backfill mode) | 5 | 5 | `9fc9a4a50b51f2a9` | 1 | 2026-12-01 23:00:00 |

- run `8e817236` (incremental): window (2026-12-01 22:50:00, 2026-12-01 23:00:00], extracted=5, inserted=0, updated=0, watermark -> 2026-12-01 23:00:00
- run `1a9801a1` (backfill): window [2026-12-01 00:00:00, 2026-12-02 00:00:00), extracted=5, inserted=0, updated=0, watermark -> 2026-12-02 00:00:00

**Result:** row count, content hash (all columns incl. `_run_id`) and Delta version identical across all three runs -> PASS. Run #2 re-read the 10-minute lookback overlap (5 rows) and matched them; run #3 re-read the whole day (5 rows). Both updated 0 rows, so no new table version was written.

## 3. Day 2: updated record, late-arriving record, stale out-of-order record
Watermark before run: 2026-12-01 23:00:00. A naive extract on `updated_at > watermark` would return order_ids [2, 6] and silently **miss order 7** (updated_at 2026-12-01 08:00:00).
Extracting on `ingested_at` instead:
- run `d4a34725` (incremental): window (2026-12-01 22:50:00, 2026-12-02 23:00:00], extracted=7, inserted=2, updated=1, watermark -> 2026-12-02 23:00:00
```
 order_id  customer_id  amount_usd  status          updated_at         ingested_at
        2          101        40.0 SHIPPED 2026-12-02 10:00:00 2026-12-02 23:00:00
        3          102        15.0     NEW 2026-12-01 11:00:00 2026-12-01 23:00:00
        6          105        70.0     NEW 2026-12-02 11:00:00 2026-12-02 23:00:00
        7          106        12.0     NEW 2026-12-01 08:00:00 2026-12-02 23:00:00
```
- order 2: status updated NEW -> SHIPPED (newer updated_at wins)
- order 7: late-arriving row inserted even though its business time is before the watermark
- order 3: stale version (10:30) ignored; target keeps the 11:00 version with 1500 cents
**Reconciliation (after day 2):** target vs full recompute from source -> MATCH (7 rows, 0 duplicate keys)

## 4. Watermark saved only after success: crash between MERGE and watermark commit
- run raised: `[2c80426b] simulated crash after MERGE, before watermark commit`
- watermark before 2026-12-02 23:00:00, after failed run 2026-12-02 23:00:00 -> unchanged (PASS)
| point | rows | distinct keys | content hash | delta version | watermark |
|---|---|---|---|---|---|
| after failed run (MERGE had committed) | 8 | 8 | `2897c81b7db92f77` | 3 | 2026-12-02 23:00:00 |
| after recovery rerun | 8 | 8 | `2897c81b7db92f77` | 3 | 2026-12-03 23:00:00 |

- run `9560b177` (incremental): window (2026-12-02 22:50:00, 2026-12-03 23:00:00], extracted=6, inserted=0, updated=0, watermark -> 2026-12-03 23:00:00

**Result:** recovery rerun re-extracted the same rows and updated 0, inserted 0; content hash unchanged, no duplicates, watermark now advanced to 2026-12-03 23:00:00.
**Reconciliation (after recovery):** target vs full recompute from source -> MATCH (8 rows, 0 duplicate keys)

## 5. Three bad days (Dec 4-6) loaded with buggy transform v1, then backfilled
Target after the bad days (amounts 10x too small):
```
 order_id  customer_id  amount_usd  status          updated_at         ingested_at
        6          105         7.0 SHIPPED 2026-12-05 10:00:00 2026-12-05 23:00:00
        9          108        10.0     NEW 2026-12-04 09:00:00 2026-12-04 23:00:00
       10          109         2.0     NEW 2026-12-04 10:00:00 2026-12-04 23:00:00
       11          110         3.3     NEW 2026-12-05 09:00:00 2026-12-05 23:00:00
       12          111         0.8     NEW 2026-12-06 09:00:00 2026-12-06 23:00:00
```
**Reconciliation (before backfill, expected to fail):** target vs full recompute from source -> MISMATCH (12 rows, 0 duplicate keys)
```
   amount_usd      
         self other
5        70.0   7.0
8       100.0  10.0
9        20.0   2.0
10       33.0   3.3
11        8.0   0.8
```

Bug fixed and deployed. Day 7 runs on v2 and also updates order 9, which was first loaded on a bad day:
- run `18bf8621` (incremental): window (2026-12-06 22:50:00, 2026-12-07 23:00:00], extracted=3, inserted=1, updated=1, watermark -> 2026-12-07 23:00:00

Backfill Dec 4, 5, 6 one day at a time (oldest first), MERGE in backfill mode (rewrite same version only if values differ):
- run `413a2dc4` (backfill): window [2026-12-04 00:00:00, 2026-12-05 00:00:00), extracted=2, inserted=0, updated=1, watermark -> 2026-12-05 00:00:00
- run `ce160292` (backfill): window [2026-12-05 00:00:00, 2026-12-06 00:00:00), extracted=2, inserted=0, updated=2, watermark -> 2026-12-06 00:00:00
- run `dc330921` (backfill): window [2026-12-06 00:00:00, 2026-12-07 00:00:00), extracted=1, inserted=0, updated=1, watermark -> 2026-12-07 00:00:00
```
 order_id  customer_id  amount_usd  status          updated_at         ingested_at
        6          105        70.0 SHIPPED 2026-12-05 10:00:00 2026-12-05 23:00:00
        9          108       100.0 SHIPPED 2026-12-07 09:00:00 2026-12-07 23:00:00
       10          109        20.0     NEW 2026-12-04 10:00:00 2026-12-04 23:00:00
       11          110        33.0     NEW 2026-12-05 09:00:00 2026-12-05 23:00:00
       12          111         8.0     NEW 2026-12-06 09:00:00 2026-12-06 23:00:00
       13          112        41.0     NEW 2026-12-07 10:00:00 2026-12-07 23:00:00
```
- incremental watermark before/after backfill: 2026-12-07 23:00:00 / 2026-12-07 23:00:00 -> unchanged (PASS)
- order 9 keeps its newer day-7 version (SHIPPED); the backfill of its day-4 version was rejected by the guard
**Reconciliation (after backfill):** target vs full recompute from source -> MATCH (13 rows, 0 duplicate keys)

Rerun the whole backfill a second time (idempotency of the backfill itself):
| point | rows | distinct keys | content hash | delta version | watermark |
|---|---|---|---|---|---|
| after backfill pass 1 | 13 | 13 | `9d4ec0d4a3dc709b` | 10 | 2026-12-07 23:00:00 |
| after backfill pass 2 | 13 | 13 | `9d4ec0d4a3dc709b` | 10 | 2026-12-07 23:00:00 |

**Result:** identical (PASS)

## 6. Control table (watermark log) and Delta history
```
                   job_name   run_id        mode           watermark  rows_extracted  rows_inserted  rows_updated  target_version
         orders_incremental 51c48f12 incremental 2026-12-01 23:00:00               5              5             0               1
         orders_incremental 8e817236 incremental 2026-12-01 23:00:00               5              0             0               1
orders_incremental_backfill 1a9801a1    backfill 2026-12-02 00:00:00               5              0             0               1
         orders_incremental d4a34725 incremental 2026-12-02 23:00:00               7              2             1               2
         orders_incremental 9560b177 incremental 2026-12-03 23:00:00               6              0             0               3
         orders_incremental 0f491507 incremental 2026-12-04 23:00:00               4              2             0               4
         orders_incremental a03b57aa incremental 2026-12-05 23:00:00               4              1             1               5
         orders_incremental c88242c9 incremental 2026-12-06 23:00:00               3              1             0               6
         orders_incremental 18bf8621 incremental 2026-12-07 23:00:00               3              1             1               7
orders_incremental_backfill 413a2dc4    backfill 2026-12-05 00:00:00               2              0             1               8
orders_incremental_backfill ce160292    backfill 2026-12-06 00:00:00               2              0             2               9
orders_incremental_backfill dc330921    backfill 2026-12-07 00:00:00               1              0             1              10
orders_incremental_backfill deaf08d6    backfill 2026-12-05 00:00:00               2              0             0              10
orders_incremental_backfill 4f9bb961    backfill 2026-12-06 00:00:00               2              0             0              10
orders_incremental_backfill 6e1c701d    backfill 2026-12-07 00:00:00               1              0             0              10
```
The crashed run has no row: the watermark log only ever contains committed runs.

Target Delta history: 11 commits (MERGE, WRITE). Any bad backfill can be undone with `DeltaTable(TARGET).restore(<version>)`.
