#!/usr/bin/env python3
"""
Scheduled update for model v2 (Phase 4 of the 2026 refresh).

Two modes:

  refresh  Pull the latest BLS payrolls (CES, seasonally adjusted) and JOLTS, re-score the track
           record and re-export the dashboard. The model is not re-run, so the dashboard's
           forecast does not move; only the observed numbers and the verdicts can.
  full     Everything in refresh, plus a new model run: a new Anthropic Economic Index release,
           legacy BLS employment levels and BEA investment are collected, and model v2 (all stages)
           is run on the latest BLS month. Output: data/model_runs/v<version>_on_<YYYY-MM>/.

  auto     (the scheduled default) full if Anthropic has published an Economic Index release newer
           than the one the newest model run used, otherwise refresh.

It never writes to data/baselines/ or data/forecasts/ (frozen, published forecasts): it stops
with an error if either changed.

Usage (repo root; collection needs BLS_API_KEY):
  python scripts/run_quarterly_v2.py                       # auto
  python scripts/run_quarterly_v2.py --mode full
  python scripts/run_quarterly_v2.py --mode full --skip-collect --runs-dir /tmp/runs   # offline check
"""
import argparse
import json
import os
import subprocess
import sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("utils", "analysis", "collection", "validation"):
    sys.path.insert(0, os.path.join(ROOT, "scripts", sub))
import latest_inputs  # noqa: E402
from export_dashboard import latest_run  # noqa: E402
from model_v2 import MODEL_VERSION  # noqa: E402
from score_track_record import latest_month, load_ces  # noqa: E402

PROTECTED = ["data/baselines", "data/forecasts"]


def step(title, *args):
    print(f"\n=== {title}\n$ {' '.join(args)}", flush=True)
    subprocess.run([sys.executable, *args], cwd=ROOT, check=True)


def newest_hf_release():
    from collect_anthropic_index_v3 import list_releases
    return list_releases()[-1][3]


def run_release(run_dir):
    imp = json.load(open(os.path.join(run_dir, "ai_labor_impact_latest.json")))
    return imp["manifest"]["data_vintage"].get("economic_index_release")


def protected_unchanged():
    out = subprocess.run(["git", "status", "--porcelain", "--", *PROTECTED], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    return out.strip() == "", out


def full_run(year, month, release, runs_dir, today):
    tag = f"{year}-{month:02d}"
    inputs = os.path.join(ROOT, "data", "model_inputs", tag)
    out_dir = os.path.join(runs_dir, f"v{MODEL_VERSION}_on_{tag}")
    step("Economic Index -> job trends", "scripts/processing/process_anthropic_index_v3.py",
         "--year", str(year), "--month", str(month), "--release", release, "--output-dir", inputs)
    step("BLS employment levels -> employment stats", "scripts/processing/process_employment.py",
         "--year", str(year), "--month", str(month), "--output-dir", inputs)
    emp = os.path.join(inputs, f"employment_stats_{year}{month:02d}.json")
    trends = os.path.join(inputs, f"job_trends_{year}{month:02d}.json")
    step("Model v2, all stages", "scripts/analysis/model_v2.py", "--stage", "invest",
         "--employment", emp, "--job-trends", trends, "--year", str(year), "--month", str(month),
         "--run-date", today, "--out-dir", out_dir)
    m = json.load(open(os.path.join(out_dir, "ai_labor_impact_latest.json")))["manifest"]
    with open(os.path.join(out_dir, "README.md"), "w") as f:
        f.write(f"# Model v{MODEL_VERSION} on {tag} data\n\n"
                f"Scheduled run of `scripts/run_quarterly_v2.py`, {today}. Not frozen: the forecast being scored is "
                f"`data/forecasts/2027-frozen`.\n\nInputs: `data/model_inputs/{tag}/`, plus\n\n"
                + "".join(f"- {k}: `{v}`\n" for k, v in m["data_vintage"].items()))
    return out_dir


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["auto", "refresh", "full"], default="auto")
    ap.add_argument("--skip-collect", action="store_true", help="use the data already on disk (no network)")
    ap.add_argument("--runs-dir", default=os.path.join(ROOT, "data", "model_runs"))
    a = ap.parse_args()
    today = date.today()

    newest = latest_run()
    used = run_release(newest)
    mode = a.mode
    if mode == "auto":
        hf = newest_hf_release()
        mode = "full" if hf > (used or "") else "refresh"
        print(f"Newest Economic Index release {hf}; newest model run ({os.path.relpath(newest, ROOT)}) used {used} "
              f"-> {mode}")
    release = None
    if mode == "full":
        release = used if a.skip_collect else newest_hf_release()

    if not a.skip_collect:
        step("BLS: CES (SA) and JOLTS", "scripts/collection/collect_bls_refresh_2026.py",
             "--start-year", "2015", "--end-year", str(today.year))
        if mode == "full":
            step("Anthropic Economic Index", "scripts/collection/collect_anthropic_index_v3.py",
                 "--year", str(today.year), "--month", str(today.month))
            step("BLS employment levels (legacy collector)", "scripts/collection/collect_bls.py")
            step("BEA AI investment", "scripts/collection/collect_bea_ai_investment.py",
                 "--year", str(today.year), "--month", str(today.month))

    year, month = latest_month(load_ces(latest_inputs.ces_sa()))
    print(f"\nLatest BLS month: {year}-{month:02d}")
    if mode == "full":
        out = full_run(year, month, release, a.runs_dir, today.isoformat())
        print(f"Model run written to {out}")

    step("Score the track record", "scripts/validation/score_track_record.py")
    step("Export the dashboard", "scripts/analysis/export_dashboard.py")

    ok, changes = protected_unchanged()
    if not ok:
        sys.exit(f"Refusing to finish: frozen data changed\n{changes}")
    print(f"\nDone ({mode}).")


if __name__ == "__main__":
    main()
