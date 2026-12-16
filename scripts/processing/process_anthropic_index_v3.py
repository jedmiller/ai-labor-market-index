# scripts/processing/process_anthropic_index_v3.py
"""
Processor for Anthropic Economic Index releases from January 2026 onward.

The model (calculate_ai_impact.py, fallback displacement path) takes exactly two things from the
Economic Index, both via job_trends_<YYYYMM>.json -> industry_impacts:
  (1) the US distribution of AI usage across SOC major groups ("soc_pct"), and
  (2) one US automation / augmentation split.
process_anthropic_index_v2.py turns those into per-industry rates using hand-tuned SOC
multipliers and a SOC -> BLS supersector map. v3 only rebuilds inputs (1) and (2) from the new
layouts and then calls v2's own build_trends(), so the model sees the new data through
identical logic. Nothing about the multipliers or the industry map changes here.

MAPPING CHOICES (each one is a decision; change them only on purpose)
--------------------------------------------------------------------
A. Raw-facet layout (release_2026_01_15, release_2026_03_24): no SOC or automation facet.
   A1. soc_pct: reproduce Anthropic's own September 2025 enrichment recipe
       (aei_report_v3_preprocessing_claude_ai.ipynb, calculate_soc_distribution):
       sum onet_task_pct over tasks mapped to SOC major groups by exact (lower-cased, stripped)
       task text match against the Sept 2025 O*NET task file; "none" and "not_classified" tasks
       pooled into not_classified; normalise to 100 including not_classified.
       Check: applied to the raw August 2025 file this reproduces the enriched values the
       October 2025 model used, all 23 groups, to full precision. Jan and Mar 2026: 0 unmapped tasks.
   A2. automation/augmentation: Anthropic's recipe (calculate_automation_augmentation_metrics):
       automation = directive + feedback loop; augmentation = validation + task iteration +
       learning; "none"/"not_classified" excluded; computed on collaboration_count.
       Check: reproduces the 49.07% US automation figure for August 2025 exactly.
B. Category/metric layout (release_2026_06_26 onward):
   B1. Uses the LATEST month in the file (the June 2026 release holds April and May 2026; May
       is used). Both months are close: US automation 49.47% (Apr) vs 49.59% (May).
   B2. soc_pct: Anthropic's published soc_occupation major-group "pct" (hierarchy_level 1) for
       the US, rescaled to sum to 100. NOT recomputed from tasks, because this release uses a
       newer O*NET task list: 16% of US task usage has no text match in the Sept 2025 O*NET file
       (24% by task ID, which was renumbered), so the A1 recipe would be biased. The two methods
       differ by up to ~3 points for some groups (Sales: 11.6 native vs 14.3 task-based).
       not_classified is not published in this layout and is recorded as 0. It does not affect
       the model: v2 uses soc_pct only as relative weights within an industry.
   B3. automation/augmentation: collaboration_bucket_automation_pct / _augmentation_pct for the
       US, "overall" category. Same definition as A2: for May 2026, (directive 31.64 + feedback loop
       16.55) / (those + validation, task iteration, learning) = 49.59%, equal to the
       published bucket.
C. Release selection: the latest release published in or before the target --year/--month.
D. Population changes, not mapping choices but worth knowing when comparing vintages: the
   March 2026 release adds Max-plan users; June 2026 adds Cowork and switches from one sampled
   week to calendar months.
E. Fields kept for compatibility only: global_average_* now come from the GLOBAL row (v2 used the
   mean across ~200 countries); top_tasks lists the top US O*NET tasks. Neither feeds the model.
F. economic_primitives: US headline values of the new metrics (AI autonomy, time savings,
   education years, task success, ...). Recorded for Phase 2. The current model does not use them.

Usage:
    python scripts/processing/process_anthropic_index_v3.py --year 2026 --month 11
"""
import argparse
import json
import logging
import os
import sys
from datetime import datetime

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from process_anthropic_index_v2 import AnthropicIndexProcessorV2  # noqa: E402

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                    handlers=[logging.StreamHandler(sys.stdout)])
logger = logging.getLogger("anthropic-index-processor-v3")

AUGMENTATION = ("validation", "task iteration", "learning")
AUTOMATION = ("directive", "feedback loop")


def _pattern_bucket(name):
    p = str(name).lower().replace("_", " ").replace("-", " ")
    if any(k in p for k in AUGMENTATION):
        return "augmentation"
    if any(k in p for k in AUTOMATION):
        return "automation"
    return None


def load_onet_lookup(reference_dir):
    onet = pd.read_csv(os.path.join(reference_dir, "onet_task_statements.csv"),
                       keep_default_na=False, na_values=[""], dtype=str)
    onet["task_normalized"] = onet["Task"].str.lower().str.strip()
    soc = pd.read_csv(os.path.join(reference_dir, "soc_structure.csv"), dtype=str)
    soc = soc[soc["soc_major_group"].notna()].drop_duplicates("soc_major_group")
    names = {r["soc_major_group"]: r["SOC or O*NET-SOC 2019 Title"].replace(" Occupations", "").replace(" Occupation", "")
             for _, r in soc.iterrows()}
    return onet[["task_normalized", "soc_major_group"]].drop_duplicates(), names


def soc_from_tasks(task_pct, task_soc, soc_names):
    """Choice A1. task_pct: DataFrame with columns cluster_name, value (onet_task_pct)."""
    is_nc = task_pct["cluster_name"].str.contains("not_classified", na=False) | (task_pct["cluster_name"] == "none")
    not_classified = task_pct.loc[is_nc, "value"].sum()
    real = task_pct[~is_nc].copy()
    real["task_normalized"] = real["cluster_name"].str.lower().str.strip()
    merged = real.merge(task_soc, on="task_normalized", how="left")
    unmapped = merged[merged["soc_major_group"].isna()]
    by_group = merged.groupby("soc_major_group")["value"].sum()
    total = by_group.sum() + not_classified
    soc = {soc_names.get(code, code): {"soc_pct": float(v / total * 100)} for code, v in by_group.items()}
    soc["not_classified"] = {"soc_pct": float(not_classified / total * 100)}
    return soc, {"unmapped_tasks": int(unmapped["cluster_name"].nunique()),
                 "unmapped_share_pct": float(unmapped["value"].sum())}


def automation_from_counts(collab):
    """Choice A2. collab: DataFrame with columns cluster_name, value (collaboration_count)."""
    buckets = collab.assign(bucket=collab["cluster_name"].map(_pattern_bucket))
    auto = buckets.loc[buckets["bucket"] == "automation", "value"].sum()
    aug = buckets.loc[buckets["bucket"] == "augmentation", "value"].sum()
    return {"automation_pct": float(auto / (auto + aug) * 100), "augmentation_pct": float(aug / (auto + aug) * 100)}


def derive_raw_facet(df, task_soc, soc_names):
    us, glob = df[df["geo_id"] == "US"], df[df["geo_id"] == "GLOBAL"]
    task = us[(us["facet"] == "onet_task") & (us["variable"] == "onet_task_pct")][["cluster_name", "value"]]
    soc, diag = soc_from_tasks(task, task_soc, soc_names)
    rates = automation_from_counts(us[(us["facet"] == "collaboration") & (us["variable"] == "collaboration_count")])
    glob_rates = automation_from_counts(glob[(glob["facet"] == "collaboration") & (glob["variable"] == "collaboration_count")])
    prim = {}
    for _, r in us[~us["facet"].isin(["onet_task", "collaboration", "country"])].iterrows():
        if r["variable"].endswith("_mean") or r["variable"].endswith("_pct"):
            key = r["variable"] if r["variable"].endswith("_mean") else f"{r['facet']}:{r['cluster_name']}"
            prim[key] = float(r["value"])
    top = task.sort_values("value", ascending=False)
    top = top[~top["cluster_name"].isin(["none", "not_classified"])].head(15)
    period = f"{df['date_start'].min()} to {df['date_end'].max()}"
    return soc, rates, glob_rates, prim, top, period, {**diag, "soc_method": "A1 task->SOC recipe",
                                                       "automation_method": "A2 pattern counts"}


def derive_category_metric(df):
    month = sorted(df["date_start"].unique())[-1]
    df = df[df["date_start"] == month]
    us, glob = df[df["geo_id"] == "USA"], df[df["geo_id"] == "GLOBAL"]
    groups = us[(us["category_name"] == "soc_occupation") & (us["hierarchy_level"] == 1) & (us["metric_id"] == "pct")]
    total = groups["value"].sum()
    soc = {r["node_name"]: {"soc_pct": float(r["value"] / total * 100)} for _, r in groups.iterrows()}
    soc["not_classified"] = {"soc_pct": 0.0}

    def bucket(frame):
        o = frame[frame["category_name"] == "overall"].set_index("metric_id")["value"]
        return {"automation_pct": float(o["collaboration_bucket_automation_pct"]),
                "augmentation_pct": float(o["collaboration_bucket_augmentation_pct"])}

    overall = us[us["category_name"] == "overall"]
    prim = {r["metric_id"]: float(r["value"]) for _, r in overall.iterrows()
            if not r["metric_id"].startswith("artifact_")}
    task = us[(us["category_name"] == "onet") & (us["metric_id"] == "pct")]
    top = task.rename(columns={"node_name": "cluster_name"}).sort_values("value", ascending=False).head(15)
    return soc, bucket(us), bucket(glob), prim, top, month, {
        "soc_method": "B2 published soc_occupation major groups (rescaled to 100)",
        "automation_method": "B3 published collaboration buckets",
        "soc_published_sum_pct": float(total)}


class AnthropicIndexProcessorV3:
    def __init__(self, input_dir="./data/raw/anthropic_index", output_dir="./data/processed"):
        self.input_dir = input_dir
        self.output_dir = output_dir
        os.makedirs(output_dir, exist_ok=True)

    def pick_release(self, year, month, release=None):
        manifest = json.load(open(os.path.join(self.input_dir, "anthropic_index_v3_manifest.json")))["releases"]
        candidates = sorted(manifest.items())
        if release:
            candidates = [c for c in candidates if c[0] == release or c[1]["file"].startswith(f"anthropic_index_{release}")]
        else:
            candidates = [c for c in candidates if (int(c[0][8:12]), int(c[0][13:15])) <= (year, month)]
        if not candidates:
            raise FileNotFoundError(f"No v3 release on or before {year}-{month:02d} in manifest")
        return candidates[-1]

    def process(self, year, month, release=None):
        name, meta = self.pick_release(year, month, release)
        df = pd.read_csv(os.path.join(self.input_dir, meta["file"]), keep_default_na=False, na_values=[""],
                         dtype={"cluster_name": str, "node_name": str, "node_external_id": str})
        logger.info(f"Using {name} ({meta['layout']}, {meta['data_period']})")
        if meta["layout"] == "raw_facet":
            task_soc, soc_names = load_onet_lookup(os.path.join(self.input_dir, "reference"))
            soc, us_rates, glob_rates, prim, top, period, diag = derive_raw_facet(df, task_soc, soc_names)
        else:
            soc, us_rates, glob_rates, prim, top, period, diag = derive_category_metric(df)
        logger.info(f"US automation {us_rates['automation_pct']:.2f}%, SOC groups {len(soc) - 1}, {diag}")

        v2 = AnthropicIndexProcessorV2(self.input_dir, self.output_dir)
        trends = v2.build_trends(soc, {"United States": us_rates}, True,
                                 [(r["cluster_name"], float(r["value"])) for _, r in top.iterrows()], year, month)
        trends["source"] = "Anthropic Economic Index (v3 processor)"
        trends["data_format"] = meta["layout"]
        trends["source_release"] = name
        trends["source_data_period"] = period
        trends["statistics"]["global_average_automation"] = glob_rates["automation_pct"]
        trends["statistics"]["global_average_augmentation"] = glob_rates["augmentation_pct"]
        trends["statistics"]["countries_analyzed"] = 1
        trends["geographic_coverage"] = {"note": "v3 keeps US and GLOBAL only", "global": glob_rates}
        trends["mapping"] = diag
        trends["economic_primitives_us"] = prim
        trends["notes"] = [
            f"Source: {name} ({meta['layout']} layout), data period {period}",
            f"SOC distribution: {diag['soc_method']}; automation split: {diag['automation_method']}",
            "Industry rates use v2's SOC multipliers and SOC->supersector map, unchanged",
            "See process_anthropic_index_v3.py header for every mapping choice",
        ]
        out = os.path.join(self.output_dir, f"job_trends_{year}{month:02d}.json")
        with open(out, "w") as f:
            json.dump(trends, f, indent=2)
        logger.info(f"Saved {out}")
        return trends


def main():
    parser = argparse.ArgumentParser(description="Process Anthropic Economic Index data (2026+ layouts)")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--release", help="Force a release, e.g. release_2026_03_24 or 2026_03")
    parser.add_argument("--input-dir", "--input", dest="input_dir", default="./data/raw/anthropic_index")
    parser.add_argument("--output-dir", "--output", dest="output_dir", default="./data/processed")
    args = parser.parse_args()
    AnthropicIndexProcessorV3(args.input_dir, args.output_dir).process(args.year, args.month, args.release)


if __name__ == "__main__":
    main()
