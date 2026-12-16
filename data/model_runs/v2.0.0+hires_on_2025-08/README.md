# Model v2.0.0 (stages port, split, lag, manifest, hires) on October 2025 baseline data

Backtest run: `scripts/analysis/model_v2.py --stage hires` on `data/model_inputs/2025-08/`. Not a published forecast.
Scored as **in-sample** in `data/processed/track_record.json`: the lag stage's S-curve midpoint was chosen after the 2026
actuals were seen, even though it was taken from the legacy model rather than fitted to them.
