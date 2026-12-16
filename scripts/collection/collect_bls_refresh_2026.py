# scripts/collection/collect_bls_refresh_2026.py
"""
One-shot BLS collection for Phase 2 of the 2026 refresh. Meant to be run on a machine that has a
BLS API key (BLS expects the key inside the request, so it can't be injected by a proxy).

Collects:
  1. CES, seasonally adjusted, 12 supersectors, Jan 2015 onward (CES...01 series).
     Used for scoring (actuals Nov->Nov) and for the pre-AI trend (2015-2019 average growth).
  2. JOLTS, seasonally adjusted, hires and layoffs (level and rate), 12 industries, 2015 onward.
     Used by model change 3 (hiring channel).
  3. Optional: OEWS national industry-specific estimates, from a zip you download in a browser
     (bls.gov blocks scripted downloads). Reduced to sector x detailed occupation employment.
     Used by model change 1 (jobs_exposed).

Outputs (names deliberately do NOT match "*_bls_employment_*", which process_employment.py reads):
  data/raw/bls/bls_ces_sa_<YYYYMMDD>.json
  data/raw/bls/bls_jolts_<YYYYMMDD>.json
  data/raw/bls/oews/oews_sector_detailed_<vintage>.csv

Usage (from the repo root):
  BLS_API_KEY=... python3 scripts/collection/collect_bls_refresh_2026.py --oews ~/Downloads/oesm25in4
  python3 scripts/collection/collect_bls_refresh_2026.py --dry-run     # list series, no requests
"""
import argparse
import io
import json
import os
import re
import sys
import zipfile
from datetime import datetime

API = "https://api.bls.gov/publicAPI/v2/timeseries/data/"

# Supersector codes shared by CES series IDs (CES + code + 01 = all employees, thousands, SA)
CES_SUPERSECTORS = {
    "00000000": "Total Nonfarm", "10000000": "Mining and Logging", "20000000": "Construction",
    "30000000": "Manufacturing", "40000000": "Trade, Transportation, and Utilities",
    "50000000": "Information", "55000000": "Financial Activities",
    "60000000": "Professional and Business Services", "65000000": "Education and Health Services",
    "70000000": "Leisure and Hospitality", "80000000": "Other Services", "90000000": "Government",
}
# JOLTS industry codes -> same supersector names. JOLTS "600000" is PRIVATE education and health.
JOLTS_INDUSTRIES = {
    "000000": "Total Nonfarm", "110099": "Mining and Logging", "230000": "Construction",
    "300000": "Manufacturing", "400000": "Trade, Transportation, and Utilities",
    "510000": "Information", "510099": "Financial Activities",
    "540099": "Professional and Business Services", "600000": "Education and Health Services",
    "700000": "Leisure and Hospitality", "810000": "Other Services", "900000": "Government",
}
JOLTS_ELEMENTS = {"HI": "hires", "LD": "layoffs_and_discharges"}


def ces_series():
    return {f"CES{code}01": name for code, name in CES_SUPERSECTORS.items()}


def jolts_series():
    out = {}
    for ind, name in JOLTS_INDUSTRIES.items():
        for el, el_name in JOLTS_ELEMENTS.items():
            for rl, rl_name in (("L", "level"), ("R", "rate")):
                # JTS + industry(6) + state(2) + area(5) + size class(2) + element(2) + rate/level(1)
                out[f"JTS{ind}000000000{el}{rl}"] = f"{name} | {el_name} | {rl_name}"
    return out


def fetch(series, start, end, key):
    import requests
    payload = {"seriesid": list(series), "startyear": str(start), "endyear": str(end),
               "registrationkey": key, "catalog": False}
    r = requests.post(API, json=payload, timeout=60)
    r.raise_for_status()
    data = r.json()
    if data.get("status") != "REQUEST_SUCCEEDED":
        sys.exit(f"BLS request failed: {data.get('status')} {data.get('message')}")
    return data


def report(data, labels):
    ok, bad = 0, []
    for s in data["Results"]["series"]:
        rows = s.get("data", [])
        if not rows:
            bad.append(s["seriesID"])
            continue
        last = max(rows, key=lambda x: (int(x["year"]), int(x["period"][1:])))
        ok += 1
        print(f"  {s['seriesID']:24s} {labels.get(s['seriesID'], ''):60s} {len(rows):4d} obs, latest {last['year']}-{last['period']}")
    for msg in data.get("message", []):
        print("  BLS message:", msg)
    return ok, bad


def _read_oews_source(path):
    """Return (file name, bytes) of the sector-level file. Accepts the zip, the folder a browser
    unzipped it into (Safari does this automatically), or the natsector spreadsheet itself."""
    def pick(names):
        names = [n for n in names if n.lower().endswith((".xlsx", ".xls", ".csv"))]
        sector = [n for n in names if re.search(r"sector", os.path.basename(n), re.I)]
        if not sector:
            print("Could not find a sector-level (natsector) file. Files found:")
            for n in names:
                print("  ", n)
            sys.exit("Send this list to Claude.")
        return sector[0]

    if os.path.isdir(path):
        found = [os.path.join(root, f) for root, _, files in os.walk(path) for f in files]
        name = pick(found)
        return name, open(name, "rb").read()
    if os.path.isfile(path) and path.lower().endswith((".xlsx", ".xls", ".csv")):
        return path, open(path, "rb").read()  # an .xlsx is itself a zip, so check this first
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as z:
            name = pick(z.namelist())
            return name, z.read(name)
    if os.path.isfile(path):
        return path, open(path, "rb").read()
    sys.exit(f"Not found: {path}. Point --oews at the OEWS zip, its unzipped folder, or natsector_M*_dl.xlsx")


def reduce_oews(zip_path, out_dir):
    """Keep sector-level (2-digit NAICS) x detailed-occupation employment from the OEWS download."""
    import pandas as pd
    name, raw = _read_oews_source(zip_path)
    df = pd.read_excel(io.BytesIO(raw)) if name.lower().endswith(("xlsx", "xls")) else pd.read_csv(io.BytesIO(raw))
    df.columns = [c.upper() for c in df.columns]
    group_col = "O_GROUP" if "O_GROUP" in df.columns else "OCC_GROUP"
    keep = df[df[group_col].astype(str).str.lower() == "detailed"]
    cols = [c for c in ["NAICS", "NAICS_TITLE", "OCC_CODE", "OCC_TITLE", "TOT_EMP"] if c in keep.columns]
    keep = keep[cols]
    # OEWS zips are named oesm<YY>in4.zip; inner files carry M<YYYY>. Prefer the inner name.
    inner = re.search(r"m(20\d{2})", os.path.basename(name).lower())
    outer = re.search(r"oesm(\d{2})", os.path.basename(zip_path).lower())
    tag = f"may{inner.group(1)}" if inner else (f"may20{outer.group(1)}" if outer else "unknown_vintage")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"oews_sector_detailed_{tag}.csv")
    keep.to_csv(out, index=False)
    print(f"OEWS: {name} -> {out} ({len(keep)} rows, {keep['NAICS'].nunique()} sectors, "
          f"{keep['OCC_CODE'].nunique()} occupations)")
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start-year", type=int, default=2015)
    p.add_argument("--end-year", type=int, default=datetime.now().year)
    p.add_argument("--oews", "--oews-zip", dest="oews_zip",
                   help="OEWS national industry-specific download: the zip, its unzipped folder, or natsector_M*_dl.xlsx")
    p.add_argument("--output", default="./data/raw/bls")
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()

    ces, jolts = ces_series(), jolts_series()
    if a.dry_run:
        print(json.dumps({"ces": ces, "jolts": jolts}, indent=1))
        return
    if a.end_year - a.start_year >= 20:
        sys.exit("BLS allows at most 20 years per request")

    stamp = datetime.now().strftime("%Y%m%d")
    if a.oews_zip:
        reduce_oews(os.path.expanduser(a.oews_zip), os.path.join(a.output, "oews"))

    key = os.environ.get("BLS_API_KEY")
    if not key:
        sys.exit("Set BLS_API_KEY first (BLS_API_KEY=... python3 ...).")
    failed = []
    for label, series in (("ces_sa", ces), ("jolts", jolts)):
        print(f"\n{label}: {len(series)} series, {a.start_year}-{a.end_year}")
        data = fetch(series, a.start_year, a.end_year, key)
        data["collected_at"] = datetime.now().isoformat()
        data["series_labels"] = series
        out = os.path.join(a.output, f"bls_{label}_{stamp}.json")
        with open(out, "w") as f:
            json.dump(data, f, indent=1)
        ok, bad = report(data, series)
        failed += bad
        print(f"  saved {out}: {ok} series with data, {len(bad)} empty")
    if failed:
        print("\nSeries with no data (tell Claude; the rest is still usable):", ", ".join(failed))
    print("\nDone. Next: git add data/raw/bls && git commit && git push")


if __name__ == "__main__":
    main()
