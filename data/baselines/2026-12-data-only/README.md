# Baseline 2026-12, data only (frozen, do not modify)

**The October 2025 model, unchanged, run on December 2026 data.** This is the reference that every
Phase 2 model change is measured against.

| Input | Vintage |
|---|---|
| BLS CES (12 supersectors, not seasonally adjusted) | through **November 2026** (preliminary), pulled 15 Dec 2026: `data/raw/bls/20261215_bls_employment_batch_0.json` |
| Anthropic Economic Index | **June 2026 release** (May 2026 data), via `process_anthropic_index_v3.py` |
| Model code | identical to tag `baseline-2025-10`, plus pipeline fixes only (BLS file order; v2 refactor proven output-identical) |
| Clock | frozen at **2025-10-16T16:22:18** (the baseline run), so the result excludes the calendar effect |
| Monte Carlo | 500 simulations, seed 20251016 |

Top-level files are copies of `steps/s3_bls_2026_11/` (same names as `data/baselines/2025-10/`):

| File | SHA-256 |
|---|---|
| `ai_labor_impact_latest.json` | `f61b744e47ec73d869c08f3fc3aaba2ec590c49d5da4a6b5ee1c8cde3dbb477f` |
| `ai_impact_projections_full_latest.json` | `149296a4ffc58569853ca4f3f820386dd23184933e13e1c027f24998e3c4ec36` |
| `ai_impact_confidence_latest.json` | `caeff6f1512d77225f25d020733ca213cda354940df6221835df444078abf689` |
| `job_trends_202611.json` | `ddd8608b42433d79cb17aa7923dd4b6be4b1cede8ef92608f2d2f0302b73254e` |
| `employment_stats_202611.json` | `15bf4341d59e3192a2f8c26d89937c0e844c8bff7a6a124ef02227621175f08e` |

Headline: Moderate year one (2027) national **−7.55%**, against −8.48% published for 2026.

`steps/` holds every attribution step (inputs in each `summary.json`, full logs in `run.log`).
Re-run any step with `scripts/validation/run_attribution_step.py`. See `docs/CHANGELOG_MODEL.md`
for the attribution.
