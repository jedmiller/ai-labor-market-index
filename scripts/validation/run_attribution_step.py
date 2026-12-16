# scripts/validation/run_attribution_step.py
"""
Run ONE attribution step of the model refresh, isolated in its own output folder.

Each step fixes exactly which inputs the model sees, so the change in the headline between two
steps has exactly one cause (data, model, pipeline fix or calendar). It runs the existing
pipeline scripts unchanged:
    process_employment -> (job_trends: copied or built by process_anthropic_index_v3)
    -> calculate_ai_impact -> project_impact -> confidence_intervals
each under scripts/utils/run_with_clock.py, so "today" is whatever --clock says.

Inputs that the model reads but that carry no information in either vintage are held neutral
on purpose: news (file absent in both -> momentum 1.0), raw AI-job files (absent in both ->
default 3% ratio), productivity (raw BLS files lack the field it looks for -> constants).

Usage examples:
    # Old model, Aug 2025 data with the BLS file-order bug fixed, clock at the baseline run
    python scripts/validation/run_attribution_step.py --label s1_pipeline_fix --year 2025 --month 8 \
        --bls-file data/raw/bls/20251016_bls_employment_batch_0.json \
        --job-trends data/processed/job_trends_202508.json --clock 2025-10-16T16:22:18 \
        --out data/baselines/2026-12-data-only/steps/s1_pipeline_fix
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CLOCK = os.path.join(ROOT, "scripts", "utils", "run_with_clock.py")


def run(cmd, log):
    with open(log, "a") as f:
        f.write("\n$ " + " ".join(cmd) + "\n")
        f.flush()
        res = subprocess.run(cmd, cwd=ROOT, stdout=f, stderr=subprocess.STDOUT)
    if res.returncode != 0:
        sys.exit(f"Step failed ({res.returncode}): {' '.join(cmd)} - see {log}")


def summarise(out, date_str, label, inputs):
    impact = json.load(open(os.path.join(out, "processed", f"ai_labor_impact_{date_str}.json")))
    proj = json.load(open(os.path.join(out, "projections", "ai_impact_projections_full_latest.json")))
    mod = proj["scenarios"]["moderate"]
    years = sorted(mod["central_projections"])
    y1 = years[0]
    info = mod["industry_projections"].get("Information", {})
    summary = {
        "label": label,
        "inputs": inputs,
        "impact_date": impact["date"],
        "current": {
            "total_impact": impact["total_impact"],
            "jobs_affected": impact["jobs_affected"],
            "jobs_displaced": impact["jobs_displaced"],
            "jobs_created": impact["jobs_created"],
            "total_employment": impact["total_employment"],
            "market_maturity": impact["components"]["market_maturity"],
            "information_impact": impact["by_industry"]["Information"]["impact"],
        },
        "projection_year_1": y1,
        "moderate_national": {y: mod["central_projections"][y] for y in years},
        "moderate_total_nonfarm_row": {y: mod["industry_projections"]["Total Nonfarm"][y]["central"] for y in years},
        "moderate_information": {y: info[y]["central"] for y in years if y in info},
        "by_industry_current": {k: v["impact"] for k, v in impact["by_industry"].items()},
    }
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("--label", required=True)
    p.add_argument("--year", type=int, required=True, help="Impact date year (the data month)")
    p.add_argument("--month", type=int, required=True)
    p.add_argument("--bls-file", required=True, help="The ONE raw BLS pull this step uses")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--job-trends", help="Existing job_trends JSON to use as-is")
    src.add_argument("--aei-release", help="Build job_trends with process_anthropic_index_v3, e.g. 2026_06")
    p.add_argument("--clock", required=True, help="Frozen 'now' for every script, ISO date/time")
    p.add_argument("--out", required=True)
    p.add_argument("--seed", type=int, default=20251016)
    p.add_argument("--simulations", type=int, default=500, help="500 matches the Oct 2025 run")
    a = p.parse_args()

    date_str = f"{a.year}{a.month:02d}"
    out = os.path.join(ROOT, a.out) if not os.path.isabs(a.out) else a.out
    if os.path.exists(out):
        shutil.rmtree(out)
    processed, projections = os.path.join(out, "processed"), os.path.join(out, "projections")
    os.makedirs(processed)
    os.makedirs(projections)
    log = os.path.join(out, "run.log")
    py = sys.executable
    clocked = [py, CLOCK, a.clock]

    with tempfile.TemporaryDirectory() as bls_dir:
        shutil.copy(os.path.join(ROOT, a.bls_file), bls_dir)
        run(clocked + ["scripts/processing/process_employment.py", "--year", str(a.year), "--month", str(a.month),
                       "--input-dir", bls_dir, "--output-dir", processed], log)

    target = os.path.join(processed, f"job_trends_{date_str}.json")
    if a.job_trends:
        shutil.copy(os.path.join(ROOT, a.job_trends), target)
    else:
        # Not clock-frozen: v3 reads no dates from the clock, and freezegun segfaults pandas' CSV reader.
        run([py, "scripts/processing/process_anthropic_index_v3.py", "--year", str(a.year), "--month",
                       str(a.month), "--release", a.aei_release, "--output-dir", processed], log)

    run(clocked + ["scripts/analysis/calculate_ai_impact.py", "--year", str(a.year), "--month", str(a.month),
                   "--input-dir", processed, "--output-dir", processed], log)
    impact_file = f"ai_labor_impact_{date_str}.json"
    run(clocked + ["scripts/analysis/project_impact.py", "--input-dir", processed, "--output-dir", projections,
                   "--impact-file", impact_file], log)
    run([py, CLOCK, "--seed", str(a.seed), a.clock, "scripts/analysis/confidence_intervals.py",
         "--input-dir", processed, "--output-dir", projections, "--impact-file", impact_file,
         "--simulations", str(a.simulations)], log)

    inputs = {"bls_file": a.bls_file, "job_trends": a.job_trends, "aei_release": a.aei_release,
              "clock": a.clock, "seed": a.seed, "simulations": a.simulations}
    s = summarise(out, date_str, a.label, inputs)
    print(json.dumps({"label": s["label"], "year_1": s["projection_year_1"],
                      "moderate_national_y1": s["moderate_national"][s["projection_year_1"]],
                      "current_total_impact": s["current"]["total_impact"],
                      "jobs_affected": s["current"]["jobs_affected"]}, indent=1))


if __name__ == "__main__":
    main()
