#!/usr/bin/env python3
"""
Write the one file the website reads: data/exports/dashboard_v2.json.

Everything on the dashboard comes from this file, so the cards can't disagree:
the headline, the scenario paths, the BLS supersector table, the hiring and
investment channels, and a summary of the track record.

By default it exports the newest model run (data/forecasts/* and data/model_runs/*, by data month,
then run date; a frozen forecast wins an exact tie). The frozen forecast being scored is reported separately, so the
site can say when it was frozen whichever run it shows.

Usage:
  python scripts/analysis/export_dashboard.py
  python scripts/analysis/export_dashboard.py --run-dir data/forecasts/2027-frozen
"""
import argparse
import glob
import json
import os
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NATIONAL = "Total Nonfarm"
SECTOR_ORDER = [
    "Information", "Financial Activities", "Professional and Business Services",
    "Trade, Transportation, and Utilities", "Education and Health Services", "Government",
    "Manufacturing", "Construction", "Leisure and Hospitality", "Other Services", "Mining and Logging",
]
# What the October 2025 dashboard showed, for the "what changed" note (data/baselines/2025-10).
PREVIOUS = {"model_version": "1.x (October 2025)", "run_date": "2025-10-16", "data_through": "2025-08",
            "level_2026_pct": -8.48, "current_level_pct": -6.84, "jobs_affected": -10_921_531}


FROZEN_DIR = os.path.join(ROOT, "data", "forecasts", "2027-frozen")


def latest_run():
    """Newest run by data month, then run date. Exact ties go to data/forecasts (frozen, published)."""
    best = None
    for rank, pattern in ((1, "data/forecasts/*/"), (0, "data/model_runs/*/")):
        for d in glob.glob(os.path.join(ROOT, pattern)):
            f = os.path.join(d, "ai_labor_impact_latest.json")
            if not os.path.exists(f):
                continue
            imp = json.load(open(f))
            if "manifest" not in imp or "annual_effect_nov" not in json.load(
                    open(os.path.join(d, "ai_impact_projections_full_latest.json")))["scenarios"]["moderate"]:
                continue
            key = (imp["date"], imp["manifest"].get("run_date", ""), rank)
            if best is None or key > best[0]:
                best = (key, os.path.normpath(d))
    return best[1] if best else FROZEN_DIR


def pct(x):
    return None if x is None else round(x * 100, 3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir", default=None, help="default: the newest run (see latest_run)")
    ap.add_argument("--track-record", default=os.path.join(ROOT, "data", "processed", "track_record.json"))
    ap.add_argument("--out", default=os.path.join(ROOT, "data", "exports", "dashboard_v2.json"))
    a = ap.parse_args()
    a.run_dir = a.run_dir or latest_run()
    frozen = json.load(open(os.path.join(FROZEN_DIR, "ai_labor_impact_latest.json")))

    imp = json.load(open(os.path.join(a.run_dir, "ai_labor_impact_latest.json")))
    proj = json.load(open(os.path.join(a.run_dir, "ai_impact_projections_full_latest.json")))
    tr = json.load(open(a.track_record))
    year = int(imp["date"][:4])
    nxt = str(year + 1)
    mod = proj["scenarios"]["moderate"]
    ann = mod["annual_effect_nov"]
    obs = tr.get("actuals", {})
    hires = imp.get("hiring_channel", {}).get("by_industry", {})
    inv = imp.get("investment_demand", {})

    sectors = []
    for name in SECTOR_ORDER:
        row = imp["by_industry"][name]
        h = hires.get(name, {}).get("observed_as_of_data_month", {})
        o = obs.get(name, {})
        sectors.append({
            "name": name,
            # jobs_exposed = employment x exposure_share exactly, so this recovers CES employment
            "employment": int(round(row["jobs_exposed"] / row["exposure_share"], -3)) if row.get("exposure_share") else None,
            "exposure_share": row.get("exposure_share"),
            "jobs_exposed": row.get("jobs_exposed"),
            "level_pct": pct(row["impact"]),
            "net_employment_change": row["net_employment_change"],
            "investment_jobs": row.get("jobs_investment", 0),
            "effect_next_year_pp": pct(ann[name][nxt]),
            "path_pct": {y: pct(v["central"]) for y, v in mod["industry_projections"][name].items()},
            "observed_last_year": {"growth_pct": o.get("growth_pct"), "trend_pct": o.get("trend_pct"),
                                   "gap_pp": o.get("gap_pp")} if o else None,
            "hires_gap_pp": h.get("hires_rate", {}).get("gap_pp"),
            "layoffs_gap_pp": h.get("layoffs_rate", {}).get("gap_pp"),
        })

    v2_run = next((r for r in tr["runs"] if r["label"].startswith("v2")), None)
    base_run = next((r for r in tr["runs"] if r["label"].startswith("baseline")), None)
    out = {
        "manifest": {**imp["manifest"], "export_date": date.today().isoformat(), "data_month": imp["date"],
                     "run_dir": os.path.relpath(a.run_dir, ROOT)},
        "frozen_forecast": {"run_dir": os.path.relpath(FROZEN_DIR, ROOT), "run_date": frozen["manifest"]["run_date"],
                            "data_month": frozen["date"], "scored_in": "December 2027"},
        "headline": {
            "level_pct": pct(imp["total_impact"]),
            "net_employment_change": imp["net_employment_change"],
            "jobs_exposed": imp["jobs_exposed"],
            "exposure_share": imp["exposure_share"],
            "total_employment": imp["total_employment"],
            "effect_next_year_pp": pct(ann[NATIONAL][nxt]),
            "next_year": int(nxt),
            "investment_jobs": sum(v["jobs"] for v in inv.get("counted", {}).values()),
            "definitions": imp["headline"]["definitions"],
        },
        "national": {
            "current_year": year,
            "current_level_pct": pct(imp["total_impact"]),
            "scenarios": {sc: {y: pct(v) for y, v in d["central_projections"].items()}
                          for sc, d in proj["scenarios"].items()},
            "annual_effect_pp": {y: pct(v) for y, v in ann[NATIONAL].items()},
        },
        "sectors": sectors,
        "investment": inv,
        "hiring_method": imp.get("hiring_channel", {}).get("method"),
        "previous_model": PREVIOUS,
        "track_record": {
            "published_scorecard": tr["published_scorecard_counts"],
            "v2_backtest": v2_run and {"claims": v2_run["claim_counts"], "pattern": v2_run["pattern"],
                                       "in_sample": v2_run["in_sample"]},
            "baseline_rescored": base_run and {"claims": base_run["claim_counts"], "pattern": base_run["pattern"]},
            "url": "https://raw.githubusercontent.com/jedmiller/ai-labor-market-index/main/data/processed/track_record.json",
        },
        "parameters": {"lag_months": proj.get("lag_months"), "s_curve_midpoint": imp["manifest"]["parameters"]["s_curve_midpoint"]},
    }
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(out, f, indent=2)
    print(f"wrote {os.path.relpath(a.out, ROOT)}: level {out['headline']['level_pct']}%, "
          f"exposed {out['headline']['jobs_exposed']/1e6:.1f}M, {nxt} effect {out['headline']['effect_next_year_pp']}pp")


if __name__ == "__main__":
    main()
