# Model Changelog

Every run that changes the headline is logged here, so each shift can be attributed to either data or model
(see `REFRESH_PLAN_2026` principle: old model/old data → old model/new data → new model one change at a time).

Headline = Moderate scenario, **year-one** national projection (`central_projections`, first year). Year one is
2026 for an August 2025 data date and 2027 for November 2026, because projections start the year after the data.
"Δ" is the change from the row above, so each row has exactly one cause.

| Step | One change | Year 1 | National | Δ (pts) | Information (yr 1 / current) | Jobs "affected" (current) |
|---|---|---|---|---|---|---|
| 0. Published | Oct 2025 as shipped | 2026 | **−8.48%** | | −10.61% / −4.45% | −10,897,629 |
| s0 | Projections regenerated from the impact output that shipped (inconsistency fix) | 2026 | −7.59% | +0.89 | −10.66% / −4.45% | −10,897,629 |
| s1 | Pipeline fix: BLS file order (Aug 2025, not Apr 2025, employment) | 2026 | −7.60% | −0.01 | −10.66% / −4.45% | −10,921,531 |
| s2 | Data: Economic Index June 2026 (May 2026 data) | 2026 | −7.57% | +0.03 | −10.47% / −4.37% | −10,881,757 |
| **s3** | **Data: BLS CES through Nov 2026** | 2027 | **−7.55%** | +0.02 | −10.47% / −4.37% | −10,919,575 |
| s4 | Calendar: clock moved from Oct 2025 to Dec 2026 (no data or code change) | 2027 | −6.47% | +1.08 | −5.99% / −2.57% | −9,587,986 |

**s3 is the Phase 1 result** (`data/baselines/2026-12-data-only/`). Total data effect (s1 to s3): **+0.05 pts**.
s4 is reported but not carried forward: it is an artefact of the code reading the system clock (see Phase 1 notes).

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

## Phase 1: Old model, new data (16 Dec 2026)

### Data collected
- **BLS CES**, 12 supersectors, not seasonally adjusted, through **Nov 2026** (preliminary). YoY Nov 2025 → Nov 2026:
  total nonfarm +0.49%, Information −3.69%, Financial Activities −1.11%, Manufacturing +0.84%, Construction +1.15%,
  Education and Health +1.71%. (The scorecard's −3.8% for Information is probably the seasonally adjusted series.
  Decide which series the backtest uses, and record it.)
- **Economic Index**, January, March and June 2026 releases (`collect_anthropic_index_v3.py`). US automation share of
  collaboration: 49.07% (Aug 2025) → 44.92% (Jan 2026 release) → 41.42% (Mar) → 49.59% (Jun). The populations differ
  (Max plan added in March; Cowork and calendar-month sampling in June), so this is not a clean trend.

### Format finding
The plan assumed one format change in January 2026. There were two. January and March 2026 use the old "raw facet"
layout plus new primitive facets, but with **no SOC occupation and no automation/augmentation facet**. June 2026 is a
new category/metric layout that publishes both. `process_anthropic_index_v3.py` handles both and documents each
mapping choice in its header. For the raw layout it reproduces Anthropic's own enrichment recipe, checked against
August 2025 (exact match, `tests/test_anthropic_v3.py`).

### What the attribution shows
1. **The old model barely responds to data.** A year of BLS data in which employment grew 0.5% and Information shrank
   3.7% moved the forecast by 0.02 points. In this model employment levels act only as weights; observed changes are
   never fed back. The Economic Index enters as one number (the US automation share) times fixed SOC multipliers, so
   the SOC mix hardly matters. The `industry_projections["Total Nonfarm"]` row is the same (−14.48%) in s0 to s3:
   it doesn't respond to data at all.
2. **The demand effect is a hard-coded constant.** `load_productivity_data()` looks for an `industries` key that raw BLS
   files lack, so it always falls back to defaults. No data reaches it.
3. **The calendar moves the forecast more than the data.** `calculate_market_maturity()` uses `datetime.now().year`, so
   maturity jumps from 0.5 to 0.8 in 2026 and the year-one forecast improves 1.08 points with nothing else changed.
   Phase 2 item 2 (lag plus S-curve) should tie maturity to the data date, not the system clock.
4. **About 0.9 points of the published −8.48% came from projections never being refreshed** after the 16:25 automation
   update (s0).
5. **Release choice sensitivity** (s3 with an older release): Jan 2026 −7.74%, Mar 2026 −7.89%, Jun 2026 −7.55%.

### Pipeline fixes (no model logic changed)
- `process_employment.py`: reads BLS files in date order (the newest wins); accepts `--input-dir/--output-dir`.
- `process_anthropic_index_v2.py`: trends-building moved into `build_trends()`. Output identical to the original code.
- `scripts/utils/run_with_clock.py`, `scripts/validation/run_attribution_step.py`: run steps with a frozen clock and seed.
- Known, not fixed: the orchestrator passes flags some steps reject; 6 tests in `test_projection_realism.py` already
  failed before these changes; the AI-jobs creation input always falls back to a 3% default (the expected raw files
  have never existed), in both vintages.

## Phase 2: Decisions (16 Dec 2026, Jed)

1. **Maturity is tied to the data date**, not the system clock (done inside model change 2).
2. **Scoring.** The model's headline is a *level*: employment relative to a no-AI world. The backtest scores the
   **implied annual AI effect** (change in that level over the year) against **actual growth minus the pre-AI trend**
   (2015–2019 average annual growth by supersector). Actuals are **seasonally adjusted** CES, November to November.
3. **jobs_exposed** = Anthropic observed exposure (`labor_market_impacts/2026_12/job_exposure.csv`, 756 occupations)
   weighted by BLS OEWS sector × occupation employment, rolled up to supersectors.
4. **Recalibration is allowed**, but labelled. Every parameter set after seeing 2026 data is flagged here. Backtest
   hits for 2026 under a recalibrated model are reported as **in-sample**. The new model's 2027 forecast is frozen as
   the first out-of-sample test.

## Phase 2: Findings before any model change

**Most dashboard sector figures never came from the model.** `SectorImpactMatrix.tsx` (portfolio repo) reads
`projectionsData.by_industry`, a key the projection file has never had (its sector data is under
`scenarios.<scenario>.industry_projections`). So every sector cell falls back to a hard-coded S-curve. That curve
reproduces the scorecard's dashboard figures exactly: Technology 2026 −2.74% (peaking at −12.26% in 2028), Finance −6.00%,
Healthcare −0.69%, Manufacturing −5.85%, Professional Services −3.00%, Retail −5.00%, Transportation −4.34%. The dashboard
halves of scorecard rows 3–8 and row 14 scored the placeholder, not the model. The essay figures (−4.45% Information,
−3.45% Professional Services, −11.03% Manufacturing) did come from the model's current-impact output. The national
cards (row 1, row 2) use real model values. The "Model Accuracy 48%" panel is the median of the confidence-by-year values,
not a backtest. These get fixed in Phase 3. The track record will note which number each claim used.

**The live dashboard reads `data/processed/*_latest.json` from `main` directly** (raw.githubusercontent.com). Any
`_latest` file merged to `main` changes the site immediately. Phase 2 outputs stay out of `data/processed/` until Phase 3.

## Phase 2, change 5 (built first): backtest scorer

`scripts/validation/score_track_record.py` writes `data/processed/track_record.json`. It is built first, so every
later model change gets a before-and-after score. The claims registry is `data/track_record/claims.json`: the 15
scorecard claims, each with its published value, where that value came from (model projection, model current level,
dashboard fallback, essay text) and the scorecard's own verdict. The dashboard does not read `track_record.json`, so
writing it to `data/processed/` doesn't change the live site. The rule above applies to `_latest` files.

**Verdict thresholds (proposed here; not in the plan, so open for Jed's review):**
- Hit: |model − observed| ≤ max(0.5 pp, 0.5 × |observed|).
- Partial: same sign, both beyond ±0.25 pp, **and** the model's size within 3× of the observed size.
- Miss: otherwise.

The size test was added after the first run. Without it, the old model's Construction call (−12.5 pp predicted, −2.3 pp
observed) counted as Partial just because nearly every sector grew below trend. A rule that flattering to a model we
know missed is too lenient.

**Robustness column.** Difference-in-differences: each side minus the mean of the low-exposure supersectors (bottom third
by exposure share: Leisure and Hospitality, Mining and Logging, Construction). It strips out slowdowns common to every
sector, which the trend method would count as AI.

**Baseline score (published model, data through Aug 2025, scoring Nov 2025 → Nov 2026):**

| Target | Model AI effect (pp) | Observed gap vs trend (pp) | Official | Robust |
|---|---:|---:|---|---|
| Total Nonfarm | −1.64 | −1.04 | Partial | Miss |
| Information | −6.17 | −5.02 | Hit | Miss |
| Financial Activities | −8.44 | −3.00 | Partial | Miss |
| Professional and Business Services | −4.66 | −0.97 | Miss | Miss |
| Education and Health Services | −4.30 | −0.57 | Miss | Miss |
| Trade, Transportation, and Utilities | −10.11 | −0.33 | Miss | Miss |
| Manufacturing | −14.11 | −0.07 | Miss | Miss |
| Government | −8.92 | −0.88 | Miss | Miss |
| Other Services | −10.81 | −0.69 | Miss | Miss |
| Construction / L&H / Mining | −12.5 / −10.0 / −13.0 | −2.27 / −2.27 / +2.03 | Miss | n/a (reference group) |

Targets: 1 Hit, 2 Partial, 9 Miss. Claims (15): 2 Hit, 4 Partial, 6 Miss, 3 Too early, against the published scorecard's
2 Hit, 2 Partial, 8 Miss, 3 Too early. Rows 1 and 2 move from Miss to Partial **only because the trend method credits
the 2026 national slowdown to AI**. The robustness column calls them Misses. The scorecard compared the published *level*
(−8.48%) with raw growth (+0.5%). This scorer compares the *change* in level (−1.64 pp) with growth minus trend (−1.04 pp).

Two old-model defects show up here. (a) Sector projection paths don't join the current sector levels: Information goes
from −4.45% (current) to −10.61% (2026), so the implied one-year effect is −6.2 pp while the national path implies −1.6 pp.
(b) Every sector is predicted to fall, by 4 to 14 pp. The data-only run (data through Nov 2026) can't be scored on 2026,
because its data year is the target year. It gets scored on 2027.

## Phase 2 model changes (model v2, `scripts/analysis/model_v2.py`)

Every change is a stage of one module, so each can be switched on alone. All backtest runs use the October 2025
input set in `data/model_inputs/2025-08/` (data month Aug 2025, BLS pull of 16 Oct 2025 with the file-order fix).
Headline = moderate scenario, national, as a level against a no-AI world.

### Stage `port` (no model change)

The legacy calculator and projector, ported formula for formula. Reproduces the legacy current impact and all
projections to 1e-12 on both the Oct 2025 and Nov 2026 inputs (`tests/test_model_v2.py`). The maturity year is passed
in, not read from the clock. Porting found one more legacy defect, **kept in the port**: capacity utilization compares
current employment with itself (the input has no `previous` key), so it is always 0.7 and the employment-growth logic
never runs.

Headline: current −6.85%, 2026 −7.60% (identical to step s1).

### Stage `split` (plan change 1)

Two numbers, where the legacy model had one. **jobs_exposed** = sector employment × Anthropic observed exposure share
(OEWS-weighted). **net_employment_change** = the old `jobs_affected`, which is kept as a deprecated alias for the
current dashboard. On Oct 2025 data:

| | Before | After |
|---|---|---|
| Headline level, current / 2026 | −6.85% / −7.60% | −6.85% / −7.60% (unchanged by construction) |
| Jobs exposed | n/a | 22.7M (14.2% of payrolls) |
| Net employment change | −10.92M ("jobs affected") | −10.92M |

The split shows an inconsistency in the legacy model. In four sectors its net loss is larger than the number of jobs AI
touches at all: Leisure and Hospitality (−1.37M net vs 0.69M exposed), Construction (−0.75M vs 0.69M), Manufacturing
(−1.41M vs 1.14M) and Mining (−0.06M vs 0.04M). In Information, the most exposed sector (32%), it predicts the smallest
loss rate of any sector after Professional Services. Displacement is driven by generic sector parameters, not by
exposure. Caveat: the exposure file is from Dec 2026, so on Oct 2025 data `jobs_exposed` uses a later vintage. It is
reported, not scored.

### Stage `lag` (plan change 2)

Displacement follows adoption by a lag, and the linear maturity ramp (`+0.1 × year`) is replaced by a logistic S-curve
offset by the lag. Maturity is read from the data date, never the clock (Jed's decision 1). The static components
become long-run potentials: `level(t) = (−D + C) × A(t − lag) + demand`. Parameter choices, none fitted to 2026:
- Speed k per sector = the legacy `adoption_speed` × (1 + the scenario's `implementation_acceleration`). These are existing parameters.
- **Midpoint 2024.0** (new parameter). It is the middle of the legacy maturity function's "growth stage" (2023–2025),
  so the curve is the smooth version of the legacy model's own step function.
- Scenarios also scale the potential by (1 + `adoption_growth`)/1.30, which leaves moderate equal to the static components.
- Sector and national paths now come from one formula. National is the employment-weighted sum of sectors. This removes
  the legacy defect where sector projections did not join the current sector levels.
- The model now publishes Nov-to-Nov annual effects (`annual_effect_nov`), the same window as the actuals. The scorer uses them.

Note: the essay's "displacement 18–36 months *before creation*" would need a second lag between displacement and creation.
The plan specifies only the adoption → displacement lag, so creation rides the same lagged curve. That isn't changed here.

| Oct 2025 data | port | lag 24 (default) | lag 18 | lag 36 |
|---|---:|---:|---:|---:|
| Current level | −6.85% | −1.87% | −2.67% | −0.63% |
| 2026 level | −7.60% | −3.44% | −4.07% | −1.87% |
| 2030 level | −1.93% | −5.37% | −5.40% | −5.27% |
| 2026 national AI effect (pp) | −0.75 | −1.51 | −1.24 | −1.39 |
| Targets: Hit / Partial / Miss | 2 / 1 / 9 | 6 / 2 / 4 | 6 / 2 / 4 | 7 / 1 / 4 |
| Robust: Hit / Miss (of 9) | 1 / 8 | 4 / 5 | 3 / 6 | 4 / 5 |

(The port's 2026 national effect, −0.75 pp, differs from the published −1.64 pp because the published projection
file was generated from an earlier impact file than the one shipped beside it. See step s0.)

**The shape of the forecast changes most.** Losses build over 2026–2030 instead of landing in year one and then shrinking.
The legacy path recovered toward zero because creation grew linearly while displacement didn't. The default stays at 24
months: 36 scores one target better, but picking it for that reason would be tuning to the backtest.

**Read the score with care.** The improvement is mostly a scale effect. Every sector now gets a similar effect of
−0.9 to −2.2 pp, and most sectors grew 1–3 pp below their 2015–19 trend for reasons that include more than AI. The trend
method credits that to AI. The robustness column is less impressed: 4 Hit, 5 Miss. Information, the one real AI signal,
flips from Hit to Miss (−1.2 pp modelled vs −5.0 pp observed), and Manufacturing and TTU are still predicted to fall when they
didn't. The sector ranking still comes from the generic legacy sector parameters, not from exposure.

### Stage `manifest` (plan change 6)

Every model output now carries `manifest`: `model_version` (`2.0.0+<stage>`), the stages on, the lag and midpoint,
`data_vintage` (latest BLS CES month, Economic Index release, exposure and OEWS files) and `run_date`. `track_record.json`
has its own manifest. `run_date` is recorded only, never used in a calculation. Headline unchanged (verified
byte-identical apart from the manifest). Built before changes 3 and 4 so their runs are stamped.

### Stage `hires` (plan change 3)

JOLTS hires and layoffs rates by supersector are an input (`scripts/analysis/hiring.py`, `bls_jolts_20261215.json`). Each
year's gross displacement increment goes first through **hires not made**, up to the sector's normal annual hires
(12 × its 2015–19 monthly hires rate), and through **layoffs** only beyond that. This adds no new parameter. The
observed **hires gap** (trailing-12-month rate minus 2015–19 average) is reported per sector, as of the data month, for
hires and for layoffs. Headline unchanged. The scorer adds a descriptive `hiring_check` (no verdict) for the scored year.

Result on Oct 2025 data: yearly displacement increments of 1–4 pp are small next to annual hires of 15–75% of employment,
so the model sends all of it through lower hiring and predicts no extra layoffs anywhere. The 2026 data mostly agree:

| Year to Oct 2026, vs 2015–19 | Hires gap (pp/month) | Layoffs gap (pp/month) |
|---|---:|---:|
| Total Nonfarm | −0.44 | −0.16 |
| Construction | −1.32 | −0.85 |
| Professional and Business Services | −1.06 | −0.04 |
| Leisure and Hospitality | −0.79 | −0.41 |
| Financial Activities | −0.52 | −0.12 |
| **Information** | −0.19 | **+0.67** |
| Manufacturing | −0.15 | −0.10 |

Hiring is below its 2015–19 pace everywhere, and layoffs are at or below baseline everywhere except **Information**, the
most exposed sector. There, the losses came through job cuts, which the hiring-first rule says shouldn't happen this early.
The hires gap is not a net employment effect (fewer hires partly offsets fewer quits), and it covers every cause of the
"low-hire, low-fire" market, so it isn't scored. The age split (22–25) remains a stretch goal. The Stanford/ADP results
are cited in the track record as a benchmark only.

### Stage `exposure` (recalibration; approved by Jed 16 Dec 2026, not in the plan)

Each sector's displacement potential now comes from its measured AI exposure, not from the generic legacy parameters
(`displacement_factor`, capacity utilization): **D_s = D_national × e_s / e_national**. The national potential is
unchanged (8.8% at full adoption), so this only moves displacement between sectors. Because D_national / e_national ≈ 0.61,
no sector can lose more jobs to displacement than it has exposed. Creation and demand are unchanged. **Flags:** set
after seeing 2026 data, so every 2026 score from here is in-sample. On Oct 2025 data the exposure file (Dec 2026) is
also look-ahead.

| Oct 2025 data, scoring 2026 | Published | `hires` | `exposure` |
|---|---:|---:|---:|
| 2026 level (moderate) | −8.48% | −3.44% | −3.55% |
| 2026 national AI effect (pp) | −1.64 | −1.51 | −1.66 |
| Information AI effect (pp; observed −5.02) | −6.17 | −1.25 | **−5.35** |
| Financial Activities (obs −3.00) | −8.44 | −1.77 | −4.86 |
| Professional and Business Services (obs −0.97) | −4.66 | −1.26 | −3.04 |
| Manufacturing (obs −0.07) | −14.11 | −1.90 | −0.69 |
| Leisure and Hospitality (obs −2.27) | −10.03 | −1.75 | −0.21 |
| Targets: Hit / Partial / Miss | 1 / 2 / 9 | 6 / 2 / 4 | 3 / 3 / 6 |
| Robust: Hit / Partial / Miss | 0 / 0 / 9 | 4 / 0 / 5 | 2 / 1 / 6 |
| **Cross-sector correlation, model vs observed** | **−0.40** | **−0.07** | **+0.67** |
| Robust correlation | −0.36 | −0.19 | **+0.90** |
| Mean absolute error (pp) | 8.10 | 1.38 | 1.26 |

**The hit count falls and the model gets better.** Before this stage, the model gave every sector a similar ~1.5 pp
loss. In a year when nearly every sector grew below trend, that collects hits without knowing where AI matters. Its
predictions were uncorrelated with what happened. With exposure, the model puts the losses where they occurred
(Information, Finance) and largely clears Manufacturing. It now "misses" Construction and Leisure and Hospitality
because it says, correctly, that AI isn't why those sectors slowed. The trend method charges it for that. Professional
Services (−3.0 vs −1.0) and TTU (−2.2 vs −0.3) are now the largest overshoots. The scorer reports these pattern statistics
as a diagnostic next to the verdicts (`pattern` in `track_record.json`). The verdict rule is unchanged.

### Stage `invest` (plan change 4)

New input: BEA NIPA bulk files (no key), extracted by `scripts/collection/collect_bea_ai_investment.py` to
`data/raw/bea/bea_ai_investment_20261216.json`. (Census construction spending now needs an API key, so BEA's own
data-center series, Table 5.4.5, is used instead.) `scripts/analysis/investment.py` turns AI capital spending above its
2022 level into jobs: excess spending × domestic share × 0.6 (the legacy `labor_share`) ÷ BEA compensation per FTE.
The model sees only quarters published by the data month. Projection: the observed job share grows along the national
adoption curve (unlagged).

| Channel (as of Aug 2025 data) | Excess over 2022 | Jobs | Status |
|---|---:|---:|---|
| Data-center structures → Construction | $31.0B/yr | 219k (2.6% of construction) | counted |
| Computers and peripherals → Manufacturing | $56.1B/yr, but net imports +$66.8B | 0 (marginal domestic share 0) | counted (= 0) |
| Power structures → Utilities/Construction | $38.4B/yr | n/a | reported, not counted |
| Electrical transmission apparatus → Manufacturing | $14.3B/yr | n/a | reported, not counted |

As of Nov 2026 the data-center channel is 360k jobs ($53.4B excess, and an $86B annual rate in Q3 2026). The computer
hardware boom shows up almost entirely as imports, so it adds no domestic manufacturing jobs in this accounting. Power and
grid investment grew, but these data can't separate AI demand from grid and clean-energy spending. Counting it would mean
inventing an AI share, so it is left out and reported. Utilities therefore get no investment term. The 0.6 labor share
credits supply-chain labor to the producing sector, so the construction figure is an upper bound for construction itself.

**Clip bounds revisited.** The legacy demand clip [−0.2, +0.3] has never bound: legacy demand ranges from −2.7%
(Manufacturing) to +2.7% (Professional Services), and with investment Construction reaches +2.0%. The bounds now apply
to legacy demand plus investment, and they are kept as a safety rail rather than tightened. Tightening them to "fit"
would be a parameter chosen with 2026 in view, and they don't affect any current number. The displacement clip [0, 0.8]
and creation clip [0, 0.5] don't bind either.

| Oct 2025 data | `exposure` | `invest` |
|---|---:|---:|
| Current level / 2026 level | −1.80% / −3.55% | −1.64% / −3.38% |
| Construction 2026 AI effect (obs −2.27 pp) | −0.70 | −0.49 |
| Targets H / P / M; robust H / P / M | 3/3/6; 2/1/6 | 3/3/6; 2/1/6 |
| Correlation; robust correlation | 0.67; 0.90 | 0.66; 0.90 |

The term barely moves the 2026 backtest. From August 2025, the model holds capex to the adoption curve (+7% a year) and
can't foresee the 2026 surge (+75% from Q2 2025 to Q3 2026). It matters more for the forward forecast, which starts from
the Nov 2026 level.

## Phase 2: Result

**Backtest** (Oct 2025 data, scored against Nov 2025 → Nov 2026; v2 is in-sample):

| | Published scorecard | Published model, rescored | Model v2.0.0 |
|---|---|---|---|
| 15 claims: Hit / Partial / Miss / Too early | 2 / 2 / 8 / 3 | 2 / 4 / 6 / 3 | **3 / 4 / 5 / 3** |
| 12 targets (official) | n/a | 1 / 2 / 9 | 3 / 3 / 6 |
| 9 targets (robust) | n/a | 0 / 0 / 9 | 2 / 1 / 6 |
| Cross-sector correlation (robust) | n/a | −0.40 (−0.36) | **+0.66 (+0.90)** |
| Mean absolute error | n/a | 8.1 pp | 1.3 pp |

**Done-when test: met, narrowly, and in-sample.** Model v2 beats the baseline's 2 hits / 8 misses with 3 hits / 5 misses
on the same claims. The bigger gain is in the pattern: the old model's sector calls ran opposite to what happened, and the
new model's line up with it. It still misses the 2026 national slowdown in size (−1.65 pp modelled vs −1.04 pp by the
trend method; the robustness column says less of it was AI). It overshoots Professional Services and TTU. And it can't tell
that Construction and Leisure and Hospitality slowed for non-AI reasons, which the trend method counts against it.
Because exposure-based displacement and the S-curve midpoint were chosen after the 2026 data were seen, this is not a
clean test.

**The clean test is the frozen 2027 forecast** in `data/forecasts/2027-frozen/` (claims 16–21). Moderate, Nov 2026 → Nov
2027: national −0.90 pp, Information −1.91, Financial Activities −2.14, Professional and Business Services −1.47, TTU
−1.04, Manufacturing −0.40. The S-curve says most of the adjustment in the exposed sectors has already happened, so the
effect fades after 2027. Score it in December 2027.

**Headline on current data** (Nov 2026, moderate): level −3.63% against a no-AI world (net −5.8M jobs), with 22.9M jobs
exposed (14.3%). For comparison, the unchanged model on the same data said −6.81% current and −7.55% for 2027. Stage
by stage on the Nov 2026 data, current level: port −6.81% → lag −3.74% → exposure −3.87% → invest −3.63%. The lag (losses
build gradually instead of landing in year one) accounts for nearly all of the reduction, exposure mostly moves losses
between sectors (−0.13 pts nationally), and investment adds +0.24 pts (about 360k construction jobs). Phase 2 outputs stay out of
`data/processed/*_latest.json`. The live site switches in Phase 3.

## Phase 4: scheduled updates (December 2026)

No change to the model: an offline full run of the new pipeline on the December inputs reproduces
`data/forecasts/2027-frozen/` exactly (Python 3.10 with the pinned requirements, and 3.13; differences ≤ 1e-15).

- `.github/workflows/scheduled_update_v2.yml` runs `scripts/run_quarterly_v2.py` on the 12th of each month, after the BLS
  jobs report. If Anthropic has published an Economic Index release newer than the one the newest model run used, it does
  a **full** run: new model run in `data/model_runs/v<version>_on_<YYYY-MM>/` (inputs in `data/model_inputs/<YYYY-MM>/`).
  Otherwise a **refresh**: latest BLS payrolls and JOLTS, re-scored track record, re-exported dashboard; the forecast
  doesn't move. Full runs follow Anthropic's releases, so roughly quarterly. The check is monthly because release dates are
  irregular and GitHub switches off scheduled workflows in a public repo after 60 days without a commit.
- The legacy weekly index and monthly projections workflows (model v1) are manual-only.
- Inputs: the model and scorer read the newest dated file of each source (`scripts/utils/latest_inputs.py`) instead of a
  hard-coded date. JOLTS and BEA series are cut at the run's data month, so older runs aren't affected by newer pulls.
  Each run's manifest now also records the JOLTS and BEA files.
- Scorer 1.1.0: each claim is scored at its own year (Nov to Nov) once that November is published, and is "Too early"
  until then, so a December 2027 run keeps the 2026 claims on 2026 data. Claims with a `frozen_run` (16–21) are scored
  against that run and carry `frozen_on`. The standard runs are built in (`DEFAULT_RUNS`). Verdicts on current data are
  unchanged.
- The dashboard export shows the newest run (by data month, then run date) and reports the frozen forecast separately
  (`frozen_forecast`), so the site's "frozen on" date doesn't move with each run.
- Never written by a scheduled run: `data/baselines/`, `data/forecasts/`. The script and the workflow both stop if either
  changes.
