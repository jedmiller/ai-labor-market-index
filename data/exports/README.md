# Exports for the website

`dashboard_v2.json` is the only file the AI labor dashboard on jedmiller.me reads (Phase 3). It is written by
`scripts/analysis/export_dashboard.py` from the newest model v2 run (`data/forecasts/*` or `data/model_runs/*`, by data month, then run date) and `data/processed/track_record.json`. Every number on the dashboard comes from this one file, so the cards
can't contradict each other. The legacy `data/processed/*_latest.json` files are no longer read by the site once the
`track-record` portfolio branch ships.

The scheduled workflow (`.github/workflows/scheduled_update_v2.yml`) regenerates it every month.
