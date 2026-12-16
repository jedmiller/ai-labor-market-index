# Model inputs: October 2025 baseline data (data month 2025-08)

The backtest runs every model version on these inputs (the plan's "October 2025 baseline data").

- `employment_stats_202508.json`: `process_employment.py` on `data/raw/bls/20251016_bls_employment_batch_0.json`,
  the BLS pull of the October 2025 run, with the file-order fix (step s1 in `docs/CHANGELOG_MODEL.md`).
  The published run read an April 2025 file by mistake. This is the file it meant to read.
- `job_trends_202508.json`: copy of `data/processed/job_trends_202508.json`, the Economic Index input of the October 2025 run.
