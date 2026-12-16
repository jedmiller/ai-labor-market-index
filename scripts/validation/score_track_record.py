#!/usr/bin/env python3
"""
Score published claims and model runs against BLS payrolls.

Writes data/processed/track_record.json.

OFFICIAL VERDICT (chosen by Jed, Dec 2026): "AI effect vs trend".
  model AI effect in year Y  = level(Y) - level(Y-1), in percentage points.
      The model's headline is a LEVEL relative to a no-AI world, so the
      annual effect is the change in level. level(data year) is the run's
      current impact (e.g. data dated 2025-08 stands for 2025).
  observed AI effect in Y    = SA payroll growth Nov(Y-1)->Nov(Y)
                               minus the 2015-2019 average annual growth (pre-AI trend).

Thresholds (proposed here, documented in docs/CHANGELOG_MODEL.md):
  Hit      |model - observed| <= max(0.5pp, 0.5*|observed|)
  Partial  not a Hit, but same sign, both beyond +/-0.25pp, and the model's
           size within a factor of 3 of the observed size
  Miss     otherwise

ROBUSTNESS COLUMN (not the official verdict): difference-in-differences.
  Both sides are re-expressed relative to the mean of the low-exposure
  supersectors (bottom third by Anthropic x OEWS exposure share). This
  strips out slowdowns that hit every sector (immigration, aging, rates),
  which the trend method would otherwise count as AI.

Claims that are not a model number (essay text, commitments, AI-usage
shares) keep the scorecard verdict, marked as carried. Values the dashboard
showed from its hard-coded fallback are scored against the run's model
numbers for the same target, and flagged.

Each claim is scored at its own year (Nov(Y-1)->Nov(Y)) once November of that year is in the
CES file, and is "Too early" until then. Claims that name a frozen_run (the 2027 forecast) are
scored against that run, whichever run's row they sit in. The per-run sector table and pattern
use the latest complete year (or --year).

Usage:
  python scripts/validation/score_track_record.py            # the standard runs, newest CES pull
  python scripts/validation/score_track_record.py \
      --run baseline-2025-10=data/baselines/2025-10 \
      --run phase2=path/to/run:in_sample
"""
import argparse
import json
import os
import sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts", "collection"))
sys.path.insert(0, os.path.join(ROOT, "scripts", "analysis"))
sys.path.insert(0, os.path.join(ROOT, "scripts", "utils"))
from collect_bls_refresh_2026 import CES_SUPERSECTORS  # noqa: E402
import latest_inputs  # noqa: E402

DEFAULT_CES = latest_inputs.ces_sa()
DEFAULT_CLAIMS = os.path.join(ROOT, "data", "track_record", "claims.json")
DEFAULT_OUT = os.path.join(ROOT, "data", "processed", "track_record.json")
NATIONAL = "Total Nonfarm"
TREND_YEARS = (2015, 2019)
HIT_ABS, HIT_REL, SIGN_FLOOR, PARTIAL_RATIO = 0.5, 0.5, 0.25, 3.0
SCORER_VERSION = "1.1.0"
FIRST_SCORED_YEAR = 2026
# The runs the published track record shows. Order matters to the website: baseline first.
DEFAULT_RUNS = [
    "baseline-2025-10=data/baselines/2025-10",
    "v2.0.0=data/model_runs/v2.0.0_on_2025-08:in_sample",
    "data-only-2026-12=data/baselines/2026-12-data-only",
]


# ---------------------------------------------------------------- actuals
def load_ces(path):
    d = json.load(open(path))
    names = {f"CES{c}01": n for c, n in CES_SUPERSECTORS.items()}
    out = {}
    for s in d["Results"]["series"]:
        name = names.get(s["seriesID"])
        if not name:
            continue
        out[name] = {(int(p["year"]), int(p["period"][1:])): float(p["value"])
                     for p in s["data"] if p["period"].startswith("M") and p["period"] != "M13"}
    return out


def latest_month(ces):
    return max(ces[NATIONAL]) if ces.get(NATIONAL) else None


def complete_years(ces, month=11):
    """Years Y >= FIRST_SCORED_YEAR whose Nov(Y-1)->Nov(Y) window is fully published."""
    s = ces.get(NATIONAL, {})
    return [y for y in range(FIRST_SCORED_YEAR, max((k[0] for k in s), default=0) + 1)
            if (y, month) in s and (y - 1, month) in s]


def actuals(ces, year, month=11):
    """Nov->Nov growth, 2015-19 trend (CAGR of the same month), and the gap, in %."""
    res = {}
    y0, y1 = TREND_YEARS
    for name, s in ces.items():
        if (year, month) not in s or (year - 1, month) not in s:
            continue
        g = (s[(year, month)] / s[(year - 1, month)] - 1) * 100
        t = ((s[(y1, month)] / s[(y0, month)]) ** (1 / (y1 - y0)) - 1) * 100
        res[name] = {"start": s[(year - 1, month)], "end": s[(year, month)],
                     "growth_pct": round(g, 3), "trend_pct": round(t, 3), "gap_pp": round(g - t, 3)}
    return res


# ---------------------------------------------------------------- model
def level_paths(run_dir, scenario="moderate"):
    """{target: {year: level_pct}} with the current level at the data year."""
    impact = json.load(open(os.path.join(run_dir, "ai_labor_impact_latest.json")))
    proj = json.load(open(os.path.join(run_dir, "ai_impact_projections_full_latest.json")))
    data_year = int(str(impact["date"])[:4])
    sc = proj["scenarios"][scenario]
    paths = {NATIONAL: {data_year: impact["total_impact"] * 100}}
    paths[NATIONAL].update({int(y): v * 100 for y, v in sc["central_projections"].items()})
    for sector, v in impact.get("by_industry", {}).items():
        if sector == NATIONAL:
            continue
        p = {data_year: v["impact"] * 100}
        for y, cell in sc.get("industry_projections", {}).get(sector, {}).items():
            p[int(y)] = cell["central"] * 100
        paths[sector] = p
    # Model v2 'lag' and later publish their own Nov-to-Nov annual effects (same window as the actuals).
    annual = sc.get("annual_effect_nov")
    if annual:
        annual = {k: {int(y): v * 100 for y, v in d.items()} for k, d in annual.items()}
    meta = {"data_date": impact["date"], "data_year": data_year, "annual_effect_nov": annual,
            "manifest": impact.get("manifest") or impact.get("metadata", {}).get("manifest")}
    return paths, meta


def annual_effect(path, year):
    if year in path and (year - 1) in path:
        return path[year] - path[year - 1]
    return None


# ---------------------------------------------------------------- verdicts
def verdict(model, observed):
    if model is None or observed is None:
        return "Not scoreable"
    if abs(model - observed) <= max(HIT_ABS, HIT_REL * abs(observed)):
        return "Hit"
    if model * observed > 0 and abs(model) > SIGN_FLOOR and abs(observed) > SIGN_FLOOR \
            and 1 / PARTIAL_RATIO <= abs(model) / abs(observed) <= PARTIAL_RATIO:
        return "Partial"
    return "Miss"


def low_exposure_sectors():
    try:
        from exposure import supersector_exposure
        ex = supersector_exposure()
    except Exception as e:  # exposure inputs missing: robustness column is skipped
        print(f"warning: exposure unavailable ({e}); robustness column skipped")
        return []
    ranked = sorted((v["exposure_share"], k) for k, v in ex.items() if k != NATIONAL)
    return [k for _, k in ranked[: max(1, len(ranked) // 3)]]


def run_effects(run_dir):
    """(effects(year) -> {target: pp}, meta) for one run."""
    paths, meta = level_paths(run_dir)

    def effects(year):
        if meta["annual_effect_nov"]:
            return {k: meta["annual_effect_nov"].get(k, {}).get(year) for k in paths}
        return {k: annual_effect(p, year) for k, p in paths.items()}
    return effects, meta


def robust_scorer(effects, acts, low):
    low_obs = [acts[s]["gap_pp"] for s in low if s in acts]
    low_mod = [effects[s] for s in low if effects.get(s) is not None]
    base_obs = sum(low_obs) / len(low_obs) if low_obs else None
    base_mod = sum(low_mod) / len(low_mod) if low_mod else None

    def robust(target):
        m, o = effects.get(target), acts.get(target, {}).get("gap_pp")
        if None in (m, o, base_obs, base_mod) or target in low:
            return None, None, "Not scoreable"
        return m - base_mod, o - base_obs, verdict(m - base_mod, o - base_obs)
    return robust


_FROZEN = {}


def frozen_run(rel):
    if rel not in _FROZEN:
        _FROZEN[rel] = run_effects(os.path.join(ROOT, rel))
    return _FROZEN[rel]


def score_run(label, run_dir, in_sample, claims, acts_by_year, low, year):
    """year: the year for the sector table and pattern (latest complete year)."""
    own_effects, meta = run_effects(run_dir)
    acts = acts_by_year.get(year, {})
    effects = own_effects(year)
    robust = robust_scorer(effects, acts, low)

    targets = []
    for t in sorted(effects, key=lambda k: (k != NATIONAL, k)):
        m, o = effects[t], acts.get(t, {}).get("gap_pp")
        rm, ro, rv = robust(t)
        targets.append({"target": t, "model_effect_pp": _r(m), "observed_gap_pp": o,
                        "verdict": verdict(m, o), "robust_model_pp": _r(rm),
                        "robust_observed_pp": _r(ro), "robust_verdict": rv})

    scored = []
    for c in claims:
        cy = c.get("year") or year
        row = {"id": c["id"], "claim": c["claim"], "source": c["source"], "year": c.get("year"),
               "origin": c.get("origin", "scorecard_2026-12"),
               "projected": "; ".join(p["text"] for p in c["published"]),
               "actual": c["scorecard"]["actual"], "as_of": f"{cy}-11",
               "scorecard_verdict": c["scorecard"]["verdict"]}
        c_effects = own_effects
        if c.get("frozen_run"):
            c_effects, fmeta = frozen_run(c["frozen_run"])
            row.update(frozen_run=c["frozen_run"], frozen_on=(fmeta["manifest"] or {}).get("run_date"))
        tgt = NATIONAL if c["type"] in ("national", "national_jobs") else c.get("sector")
        if cy not in acts_by_year:
            row.update(verdict="Too early", basis="due later")
        elif tgt and c["type"] in ("national", "national_jobs", "sector") and \
                all(p["provenance"] != "essay_text" for p in c["published"]):
            eff, a = c_effects(cy), acts_by_year[cy]
            m, o = eff.get(tgt), a.get(tgt, {}).get("gap_pp")
            rm, ro, rv = robust_scorer(eff, a, low)(tgt)
            row.update(target=tgt, model_effect_pp=_r(m), observed_gap_pp=o, verdict=verdict(m, o),
                       robust_verdict=rv, basis="frozen run vs trend" if c.get("frozen_run") else "model run vs trend",
                       dashboard_fallback=any(p["provenance"] == "dashboard_fallback" for p in c["published"]))
            if c.get("frozen_run") and o is not None:
                a_t = a[tgt]
                row["actual"] = (f"{a_t['growth_pct']:+.1f}% payroll growth vs {a_t['trend_pct']:+.1f}% trend: "
                                 f"{o:+.2f} pp")
        else:
            row.update(verdict=c["scorecard"]["verdict"], basis="carried from scorecard")
        scored.append(row)

    hiring = hiring_check(run_dir, year)
    return {"label": label, "run_dir": os.path.relpath(run_dir, ROOT), "in_sample": in_sample,
            "hiring_check": hiring,
            "pattern": pattern_stats(targets),
            "data_date": meta["data_date"], "manifest": meta["manifest"], "scored_year": year,
            "targets": targets, "claims": scored,
            "claim_counts": _counts(r["verdict"] for r in scored),
            "target_counts": _counts(t["verdict"] for t in targets),
            "robust_target_counts": _counts(t["robust_verdict"] for t in targets)}


def _corr(x, y):
    if len(x) < 3:
        return None
    mx, my = sum(x) / len(x), sum(y) / len(y)
    den = (sum((a - mx) ** 2 for a in x) * sum((b - my) ** 2 for b in y)) ** 0.5
    return round(sum((a - mx) * (b - my) for a, b in zip(x, y)) / den, 3) if den else None


def pattern_stats(targets):
    """Diagnostic, not a verdict: does the model get the cross-sector pattern right?"""
    t = [r for r in targets if r["target"] != NATIONAL and r["model_effect_pp"] is not None
         and r["observed_gap_pp"] is not None]
    if not t:
        return None
    m, o = [r["model_effect_pp"] for r in t], [r["observed_gap_pp"] for r in t]
    rb = [(r["robust_model_pp"], r["robust_observed_pp"]) for r in t if r["robust_model_pp"] is not None]

    def ranks(v):
        s = sorted(v)
        return [s.index(a) for a in v]
    return {"sectors": len(t), "pearson": _corr(m, o), "spearman": _corr(ranks(m), ranks(o)),
            "mean_abs_error_pp": round(sum(abs(a - b) for a, b in zip(m, o)) / len(t), 3),
            "robust_pearson": _corr([a for a, _ in rb], [b for _, b in rb])}


def hiring_check(run_dir, year):
    """Descriptive, no verdict: the model's hiring/layoff split vs JOLTS gaps over Nov(Y-1)..Oct(Y)."""
    impact = json.load(open(os.path.join(run_dir, "ai_labor_impact_latest.json")))
    ch = impact.get("hiring_channel", {}).get("by_industry")
    if not ch:
        return None
    from hiring import hires_gap, load_jolts
    obs = hires_gap(load_jolts(), (year, 10))
    rows = {}
    for sector, v in ch.items():
        m = v["by_year"].get(str(year), {})
        o = obs.get(sector, {})
        rows[sector] = {
            "model_hires_rate_cut_pp_per_month": m.get("predicted_hires_rate_cut_pp_per_month"),
            "model_layoffs_pp": m.get("via_layoffs_pp"),
            "observed_hires_gap_pp_per_month": o.get("hires_rate", {}).get("gap_pp"),
            "observed_layoffs_gap_pp_per_month": o.get("layoffs_rate", {}).get("gap_pp"),
        }
    return {"window_end": f"{year}-10", "note": "Observed gaps are vs 2015-19 and include non-AI causes.",
            "by_industry": rows}


def _r(x):
    return None if x is None else round(x, 3)


def _counts(vs):
    out = {}
    for v in vs:
        out[v] = out.get(v, 0) + 1
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], help="label=dir[:in_sample]")
    ap.add_argument("--year", type=int, help="year for the sector tables (default: latest complete Nov->Nov)")
    ap.add_argument("--ces", default=DEFAULT_CES)
    ap.add_argument("--claims", default=DEFAULT_CLAIMS)
    ap.add_argument("--out", default=DEFAULT_OUT)
    a = ap.parse_args()
    if not a.run:
        a.run = list(DEFAULT_RUNS)

    claims = json.load(open(a.claims))["claims"]
    ces = load_ces(a.ces)
    years = complete_years(ces)
    if a.year is None:
        a.year = max(years) if years else FIRST_SCORED_YEAR
    acts_by_year = {y: actuals(ces, y) for y in sorted(set(years) | {a.year})}
    acts_by_year = {y: v for y, v in acts_by_year.items() if v}
    acts = acts_by_year.get(a.year, {})
    lm = latest_month(ces)
    low = low_exposure_sectors()
    runs = []
    for spec in a.run:
        label, rest = spec.split("=", 1)
        in_sample = rest.endswith(":in_sample")
        run_dir = rest[: -len(":in_sample")] if in_sample else rest
        if not os.path.isabs(run_dir):
            run_dir = os.path.join(ROOT, run_dir)
        runs.append(score_run(label, run_dir, in_sample, claims, acts_by_year, low, a.year))

    out = {
        "manifest": {"scorer_version": SCORER_VERSION, "run_date": date.today().isoformat(),
                     "data_vintage": {"ces_sa": os.path.basename(a.ces),
                                      "through": f"{lm[0]}-{lm[1]:02d}" if lm else None},
                     "scored_years": sorted(acts_by_year), "table_year": a.year},
        "method": {
            "official": "AI effect vs trend: model level(Y)-level(Y-1) vs SA growth Nov(Y-1)->Nov(Y) minus 2015-19 trend",
            "thresholds": {"hit": f"|diff| <= max({HIT_ABS}pp, {HIT_REL}*|observed|)",
                           "partial": f"same sign, both beyond {SIGN_FLOOR}pp, size within {PARTIAL_RATIO:g}x", "miss": "otherwise"},
            "robustness": "difference-in-differences against the mean of the low-exposure supersectors",
            "pattern": "Diagnostic: correlation and mean absolute error of model vs observed across the 11 supersectors. "
                       "Hit counts reward a uniform small loss in a year of broad slowdown; the pattern shows whether "
                       "the model knows WHERE the effect is.",
            "low_exposure_sectors": low,
            "caveat": "The trend method counts every non-AI slowdown since 2019 as AI. Read the robustness column alongside it.",
        },
        "sources": json.load(open(a.claims)).get("sources", {}),
        "published_scorecard_counts": _counts(c["scorecard"]["verdict"] for c in claims
                                              if c.get("origin", "scorecard_2026-12") == "scorecard_2026-12"),
        "actuals": acts,
        "actuals_by_year": {str(y): v for y, v in acts_by_year.items()},
        "runs": runs,
    }
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(out, f, indent=2)
    print(f"wrote {os.path.relpath(a.out, ROOT)}")
    print("published scorecard:", out["published_scorecard_counts"])
    for r in runs:
        print(f"\n[{r['label']}] data {r['data_date']}{' (in-sample)' if r['in_sample'] else ''}")
        print("  claims :", r["claim_counts"])
        print("  targets:", r["target_counts"], " robust:", r["robust_target_counts"])
        print("  pattern:", r["pattern"])
        for t in r["targets"]:
            print(f"    {t['target'][:36]:36s} model {t['model_effect_pp']!s:>8} obs {t['observed_gap_pp']!s:>7}  "
                  f"{t['verdict']:8s} | robust {t['robust_verdict']}")


if __name__ == "__main__":
    main()
