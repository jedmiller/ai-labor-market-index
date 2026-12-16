# scripts/collection/collect_anthropic_index_v3.py
"""
Collect Anthropic Economic Index releases from January 2026 onward.

Two layouts exist on HuggingFace (Anthropic/EconomicIndex):

* "raw facet" layout (release_2026_01_15, release_2026_03_24): one file per release,
  aei_raw_claude_ai_<period>.csv, columns geo_id/geography/facet/level/variable/cluster_name/value.
  Same layout as the September 2025 release's intermediate file, plus the new "economic
  primitives" facets (human_only_time, ai_autonomy, education years, task_success, ...).
  There is NO soc_occupation facet and NO automation/augmentation facet: both have to be
  derived (see process_anthropic_index_v3.py).
* "category/metric" layout (release_2026_06_26 onward): aei_claude_ai_<date>.csv, columns
  date_start/date_end/geo_id/geo_level/category_name/hierarchy_level/metric_id/value/node_name/
  node_external_id. Publishes SOC major groups and automation/augmentation buckets directly.

The full files are 90-220 MB (over GitHub's 100 MB limit), so this keeps only the rows the
model can use, for the US and GLOBAL:
  raw layout:   onet_task_pct per task, collaboration, and every non-intersection facet's
                summary statistics (no histograms, no request taxonomy)
  new layout:   overall (all metrics), soc_occupation (major groups: all metrics; detailed: pct),
                onet task-level pct
Each subset is about 1-2 MB. It also saves the O*NET task -> SOC lookups from the September
2025 release, which the raw-layout releases need.

Output (release month in the file name, data period recorded in the manifest):
    data/raw/anthropic_index/anthropic_index_<YYYY>_<MM>_claude_ai_us_subset.csv
    data/raw/anthropic_index/anthropic_index_v3_manifest.json
    data/raw/anthropic_index/reference/onet_task_statements.csv, soc_structure.csv
    data/raw/anthropic_index/labor_market_impacts/2026_12/job_exposure.csv (observed exposure)

Usage:
    python scripts/collection/collect_anthropic_index_v3.py --year 2026 --month 11
    (collects every release published in or before 2026-11 and on or after 2026-01)
"""
import argparse
import json
import logging
import os
import re
import sys
import tempfile
from datetime import datetime

import pandas as pd
import requests

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                    handlers=[logging.StreamHandler(sys.stdout)])
logger = logging.getLogger("anthropic-index-collector-v3")

HF_API = "https://huggingface.co/api/datasets/Anthropic/EconomicIndex/tree/main"
HF_FILE = "https://huggingface.co/datasets/Anthropic/EconomicIndex/resolve/main"
FIRST_V3_RELEASE = (2026, 1)
# Anthropic's occupation-level "observed exposure" (labor_market_impacts). The 2026_12 vintage
# (published 15 Dec 2026) re-links Aug/Nov 2025 usage to O*NET 27.2 with a better crosswalk.
LABOR_MARKET_FILES = [
    "labor_market_impacts/2026_12/job_exposure.csv",
    "labor_market_impacts/README.md",
]
REFERENCE_FILES = [
    "release_2025_09_15/data/intermediate/onet_task_statements.csv",
    "release_2025_09_15/data/intermediate/soc_structure.csv",
]
US_GEOS = {"US", "USA", "GLOBAL"}


def list_releases():
    resp = requests.get(HF_API, timeout=60)
    resp.raise_for_status()
    releases = []
    for item in resp.json():
        m = re.fullmatch(r"release_(\d{4})_(\d{2})_(\d{2})", item["path"])
        if item["type"] == "directory" and m:
            releases.append((int(m.group(1)), int(m.group(2)), int(m.group(3)), item["path"]))
    return sorted(releases)


def find_claude_ai_file(release):
    resp = requests.get(f"{HF_API}/{release}?recursive=true", timeout=60)
    resp.raise_for_status()
    files = [x["path"] for x in resp.json() if x["type"] == "file"]
    hits = [f for f in files if re.search(r"/aei(_raw)?_claude_ai_[^/]+\.csv$", f)]
    if len(hits) != 1:
        raise RuntimeError(f"Expected one claude_ai CSV in {release}, found {hits}")
    return hits[0]


def download(path, dest):
    with requests.get(f"{HF_FILE}/{path}", stream=True, timeout=600) as r:
        r.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in r.iter_content(chunk_size=1 << 20):
                f.write(chunk)


def keep_rows(chunk):
    """Rows the model needs, for US and GLOBAL. Layout detected from the columns."""
    chunk = chunk[chunk["geo_id"].isin(US_GEOS)]
    if "facet" in chunk.columns:  # raw facet layout
        base = ~chunk["facet"].str.contains("::", regex=False)
        keep = base & ~chunk["variable"].str.contains("histogram", regex=False) & (chunk["facet"] != "request")
        keep &= ~((chunk["facet"] == "onet_task") & (chunk["variable"] != "onet_task_pct"))
        return chunk[keep], "raw_facet"
    keep = (chunk["category_name"] == "overall") | (
        (chunk["category_name"] == "soc_occupation")
        & ((chunk["hierarchy_level"] == 1) | (chunk["metric_id"] == "pct"))
    ) | ((chunk["category_name"] == "onet") & (chunk["hierarchy_level"] == 0) & (chunk["metric_id"] == "pct"))
    return chunk[keep], "category_metric"


def collect(year, month, output_dir, force=False):
    os.makedirs(os.path.join(output_dir, "reference"), exist_ok=True)
    manifest_path = os.path.join(output_dir, "anthropic_index_v3_manifest.json")
    manifest = json.load(open(manifest_path)) if os.path.exists(manifest_path) else {"releases": {}}

    for ref in REFERENCE_FILES:
        dest = os.path.join(output_dir, "reference", os.path.basename(ref))
        if force or not os.path.exists(dest):
            logger.info(f"Downloading reference file {ref}")
            download(ref, dest)

    for lm in LABOR_MARKET_FILES:
        dest = os.path.join(output_dir, lm)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        if force or not os.path.exists(dest):
            logger.info(f"Downloading {lm}")
            download(lm, dest)

    wanted = [r for r in list_releases() if FIRST_V3_RELEASE <= (r[0], r[1]) <= (year, month)]
    if not wanted:
        logger.warning(f"No v3-era releases published on or before {year}-{month:02d}")
    for ry, rm, rd, release in wanted:
        out_name = f"anthropic_index_{ry}_{rm:02d}_claude_ai_us_subset.csv"
        out_path = os.path.join(output_dir, out_name)
        if os.path.exists(out_path) and not force:
            logger.info(f"Already collected {release} -> {out_name}")
            continue
        src = find_claude_ai_file(release)
        logger.info(f"Downloading {src}")
        with tempfile.TemporaryDirectory() as tmp:
            local = os.path.join(tmp, "full.csv")
            download(src, local)
            parts, layout, total = [], None, 0
            for chunk in pd.read_csv(local, chunksize=200_000, keep_default_na=False, na_values=[""],
                                     dtype={"cluster_name": str, "node_name": str, "node_external_id": str}):
                total += len(chunk)
                kept, layout = keep_rows(chunk)
                parts.append(kept)
        subset = pd.concat(parts, ignore_index=True)
        subset.to_csv(out_path, index=False)
        if layout == "raw_facet":
            period = f"{subset['date_start'].min()} to {subset['date_end'].max()}"
        else:
            period = ", ".join(sorted(subset["date_start"].unique()))
        manifest["releases"][release] = {
            "file": out_name, "source_file": src, "layout": layout,
            "data_period": period, "rows_source": total, "rows_kept": len(subset),
            "collected_at": datetime.now().isoformat(),
        }
        logger.info(f"Saved {len(subset)} of {total} rows ({layout}, {period}) to {out_name}")

    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    return manifest


def main():
    parser = argparse.ArgumentParser(description="Collect Anthropic Economic Index releases (2026+ layouts)")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--output", "--output-dir", dest="output_dir", default="./data/raw/anthropic_index")
    parser.add_argument("--force", action="store_true", help="Re-download files already collected")
    args = parser.parse_args()
    collect(args.year, args.month, args.output_dir, args.force)


if __name__ == "__main__":
    main()
