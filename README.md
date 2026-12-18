# Incremental load: watermark + Delta MERGE

- `incremental_load.py`: the pipeline (watermark extract, dedupe, MERGE, watermark commit after success, backfill mode)
- `demo.py`: runs every scenario and writes `run_evidence.md`
- `run_evidence.md`: output from a real run
- `DESIGN.md`: one-page design note, backfill plan, CDC comparison

```bash
pip install deltalake pandas pyarrow
python demo.py        # recreates ./lake and run_evidence.md
```

Built on delta-rs (`deltalake`), so no JVM or Spark is needed. The table format and MERGE semantics are the same as Spark Delta; `DESIGN.md` has the Spark SQL equivalent.
