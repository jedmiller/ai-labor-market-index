#!/usr/bin/env python3
"""
Collect the BEA NIPA series used by the AI investment demand term (plan change 4).

Source: BEA bulk NIPA files (no API key), apps.bea.gov/national/Release/TXT/
  NipaDataQ.txt, NipaDataA.txt, SeriesRegister.txt
Writes a small extract: data/raw/bea/bea_ai_investment_<YYYYMMDD>.json

Series (current dollars, millions; quarterly values are seasonally adjusted annual rates):
  LA001282  private fixed investment in structures: data centers        (Table 5.4.5 line 5)
  W028RC    private fixed investment in structures: power               (Table 5.4.5 line 18)
  B935RC    private fixed investment: computers and peripheral equipment (Table 5.5.5 line 4)
  C276RC    private fixed investment: electrical transmission, distribution, industrial apparatus (5.5.5)
  B850RC    exports of computers, peripherals, and parts                 (Table 4.2.5A line 11)
  B852RC    imports of computers, peripherals, and parts                 (Table 4.2.5A line 35)
Compensation per full-time equivalent employee, dollars (Table 6.6D):
  N4411C utilities, N4412C construction, N4413C manufacturing, N4420C computer and electronic products

Usage: python scripts/collection/collect_bea_ai_investment.py --year=2026 --month=12
"""
import argparse
import csv
import io
import json
import os
from datetime import date

import requests

BASE = "https://apps.bea.gov/national/Release/TXT/"
SERIES = ["LA001282", "W028RC", "B935RC", "C276RC", "B850RC", "B852RC",
          "N4411C", "N4412C", "N4413C", "N4420C"]
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def fetch(name):
    r = requests.get(BASE + name, timeout=300)
    r.raise_for_status()
    return r.text


def extract(text, wanted):
    out = {s: {} for s in wanted}
    for row in csv.reader(io.StringIO(text)):
        if row and row[0] in out and len(row) >= 3:
            out[row[0]][row[1]] = float(row[2].replace(",", ""))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--month", type=int, required=True)
    ap.add_argument("--output-dir", default=os.path.join(ROOT, "data", "raw", "bea"))
    a = ap.parse_args()

    register = {}
    for row in csv.reader(io.StringIO(fetch("SeriesRegister.txt"))):
        if row and row[0] in SERIES:
            register[row[0]] = {"label": row[1], "metric": row[2], "scale": row[4], "tables": row[5]}
    q = extract(fetch("NipaDataQ.txt"), SERIES)
    yr = extract(fetch("NipaDataA.txt"), SERIES)
    missing = [s for s in SERIES if not (q[s] or yr[s])]
    if missing:
        raise SystemExit(f"series not found: {missing}")

    os.makedirs(a.output_dir, exist_ok=True)
    stamp = date.today().strftime("%Y%m%d")
    path = os.path.join(a.output_dir, f"bea_ai_investment_{stamp}.json")
    with open(path, "w") as f:
        json.dump({"source": BASE, "collected_on": date.today().isoformat(), "target": f"{a.year}-{a.month:02d}",
                   "note": "Current-vintage BEA data; earlier quarters include revisions made after they were first published.",
                   "register": register, "quarterly": q, "annual": yr}, f, indent=1)
    latest = max(k for s in SERIES for k in q[s])
    print(f"wrote {os.path.relpath(path, ROOT)} (latest quarter {latest})")


if __name__ == "__main__":
    main()
