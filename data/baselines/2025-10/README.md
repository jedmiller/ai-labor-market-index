# Baseline 2025-10 (frozen, do not modify)

The model state published in October 2025: the dashboard and the essays.
Git tag: `baseline-2025-10` → commit `629f70c` ("Update automation rates across industries", 16 Oct 2025 16:25 PT).

## Why 629f70c and not 4fe129f

Two commits were made on 16 October 2025:

| Commit | Time (PT) | `jobs_affected` | Information current impact |
|---|---|---|---|
| `4fe129f` "Q3 AI Labor Market Projections Update" | 14:07 | −12,108,981 | −4.428% |
| `629f70c` "Update automation rates across industries" | 16:25 | **−10,897,629** | **−4.446%** |

The published figures (the dashboard's "10.9M affected" card and the essay's −4.45% for Information) match `629f70c`.
The dashboard export (`visualization_export_202508_complete.json`) was generated at 16:23 that day. The projection
files are byte-identical in both commits.

## Known inconsistency in the baseline itself

The projections (`generated_at` 13:54) were computed **before** the automation-rate change in `629f70c`, so the
published 5-year projections and the published "current impact" come from two slightly different calculator states.
That is how it shipped, and the backtest should score it as shipped.

## Contents

| File | Source path at 629f70c | SHA-256 |
|---|---|---|
| `ai_labor_impact_latest.json` | `data/processed/` | `2f152a5ac155d4a6fe4cf33af742dac647c3b4a4042012c52c7c5297013abff7` |
| `ai_impact_projections_full_latest.json` | `data/processed/projections/` | `390b8440eac89c618e21078cbbb10a83294f814f765b5f351f2bba11e74b42c1` |
| `ai_impact_confidence_latest.json` | `data/processed/projections/` | `0bc2468f77bf3c606fa76468cf8d54ae51f6ad8aa2295a45303fa5c3794fbc80` |
| `visualization_export_202508_complete.json` | `data/processed/` | `65ce7b418e4f1452d4980b161a840adad84e3420ba5e090c8163a3e43f28726e` |

Headline: Moderate scenario, 2026 national central = **−8.48%** (`scenarios.moderate.central_projections.2026`).
Data vintage: BLS CES pulled 16 Oct 2025, Anthropic Economic Index August 2025 release (`base_impact_date` 2025-08).
