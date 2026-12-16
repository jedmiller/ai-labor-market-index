# Model Changelog

Every run that changes the headline is logged here, so each shift can be attributed to either data or model
(see `REFRESH_PLAN_2026` principle: old model/old data → old model/new data → new model one change at a time).

| Step | Model | Data vintage | National 2026 (Moderate) | Information 2026 | Notes |
|---|---|---|---|---|---|
| 0. Baseline | Oct 2025 (`baseline-2025-10`, 629f70c) | BLS to Aug 2025, AEI Aug 2025 | −8.48% | −4.45% (current impact); −10.6% (projection file) | Frozen in `data/baselines/2025-10/` |

## Step 0: Baseline frozen (16 Dec 2026)

- Tagged `629f70c` as `baseline-2025-10`. The published numbers match this commit, not the earlier `4fe129f`; see
  `data/baselines/2025-10/README.md`.
- Actuals for scoring: Total nonfarm Nov 2025 → Nov 2026 +0.5% (scorecard). Information −3.8%.

### The baseline disagrees with itself

The same projection file gives two national 2026 numbers. `central_projections` (Moderate) is −8.48%, but the
`industry_projections["Total Nonfarm"]` row is −15.6%. For Information, the current-impact figure is −4.45%, while the
Moderate 2026 projection is −10.6%. The dashboard's −2.7% for Information appears nowhere in this repo's outputs, so it is
probably derived in the portfolio code. Phase 2 item 5 (the backtest) must record **which** number each claim used.

### Workflow diagnosis

Both scheduled workflows have the state `disabled_inactivity`. GitHub disables cron workflows in a public repo after 60 days
with no repository activity. The last bot commit was 29 June 2025. The weekly workflow was disabled on 31 August 2025
(about 60 days later) and the monthly projections workflow at its next scheduled slot, on 7 September 2025. The Actions API
returns no retained runs, so the July and August logs are gone. Even before they were disabled, the jobs were not producing
new results: every June 2025 bot commit targeted "2025-5" (the fallback to the latest Anthropic data it could find), and the
monthly projections workflow last committed on 28 May 2025. The October 2025 run was done by hand, not by CI. Repository
secrets (`BLS_API_KEY`, `NEWS_API_KEY`, `PAT_TOKEN`) could not be inspected from the agent session, so check before
re-enabling in Phase 4 that they haven't expired, especially `PAT_TOKEN`.
