# Frozen forecast: 2027 (first out-of-sample test of model v2)

Frozen 16 Dec 2026. **Do not edit or regenerate these files.** Score them in December 2027 with:

    python scripts/validation/score_track_record.py --year 2027 --run frozen-2027=data/forecasts/2027-frozen

Model: v2.0.0, all stages (`--stage invest`), lag 24 months, S-curve midpoint 2024.0.
Inputs: `data/baselines/2026-12-data-only/employment_stats_202611.json` (BLS CES through Nov 2026),
`job_trends_202611.json` (Economic Index release 2026-06-26), JOLTS through Oct 2026, BEA through 2026 Q3,
Anthropic exposure (Dec 2026) x OEWS May 2025.

Several parameters were set after seeing 2026 data (exposure-based displacement, the S-curve midpoint), so the 2026
backtest is in-sample. This forecast is the first test those choices haven't seen.

Moderate scenario, AI effect on payrolls (pp, Nov to Nov), the change in the modelled level against a no-AI world:

| Sector | 2027 | 2028 |
|---|---:|---:|
| Mining and Logging | -0.42 | -0.28 |
| Construction | -0.43 | -0.28 |
| Manufacturing | -0.40 | -0.16 |
| Trade, Transportation, and Utilities | -1.04 | -0.31 |
| Information | -1.91 | -0.38 |
| Financial Activities | -2.14 | -0.56 |
| Professional and Business Services | -1.47 | -0.44 |
| Education and Health Services | -0.75 | -0.44 |
| Leisure and Hospitality | -0.14 | -0.07 |
| Other Services | -0.84 | -0.43 |
| Government | -0.73 | -0.54 |
| Total Nonfarm | -0.90 | -0.37 |

Claims 16-21 in `data/track_record/claims.json` are taken from this table.

| File | SHA-256 |
|---|---|
| `ai_impact_projections_full_latest.json` | `8ec331e628a2c57e3d10c2974d915b1a980dca05f9f0c8c790725c74fa1d9c81` |
| `ai_labor_impact_latest.json` | `3723e8cb87dbed87490892cf6bd59c65b58e204fd4921458ad467d8017a8ae19` |
