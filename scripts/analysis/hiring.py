#!/usr/bin/env python3
"""
JOLTS hiring channel (plan change 3).

Observed side: the hires gap. For each supersector, the average monthly hires
rate over the trailing 12 months minus its 2015-2019 average (percentage points
of employment per month). The same for the layoffs and discharges rate.

Input: data/raw/bls/bls_jolts_<date>.json from collect_bls_refresh_2026.py
(series JTS<industry>000000000{HI|LD}{L|R}).
Notes: JOLTS industry 600000 is PRIVATE education and health; 900000 is government.
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts", "collection"))
from collect_bls_refresh_2026 import JOLTS_INDUSTRIES  # noqa: E402

sys.path.insert(0, os.path.join(ROOT, "scripts", "utils"))
import latest_inputs  # noqa: E402

DEFAULT_JOLTS = latest_inputs.jolts()  # newest pull; hires_gap() cuts at the data month
BASELINE_YEARS = (2015, 2019)


def load_jolts(path=DEFAULT_JOLTS):
    """{sector: {"hires_rate": {(y, m): v}, "layoffs_rate": {...}}}"""
    d = json.load(open(path))
    out = {}
    for s in d["Results"]["series"]:
        sid = s["seriesID"]
        ind, elem, kind = sid[3:9], sid[-3:-1], sid[-1]
        if kind != "R" or ind not in JOLTS_INDUSTRIES:
            continue
        key = {"HI": "hires_rate", "LD": "layoffs_rate"}.get(elem)
        if not key:
            continue
        vals = {(int(p["year"]), int(p["period"][1:])): float(p["value"])
                for p in s["data"] if p["period"].startswith("M") and p["period"] != "M13" and p["value"] not in ("-", "")}
        out.setdefault(JOLTS_INDUSTRIES[ind], {})[key] = vals
    return out


def _months_back(y, m, n):
    for _ in range(n):
        yield y, m
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)


def hires_gap(jolts, as_of):
    """Trailing-12-month average rate minus the 2015-19 average, for hires and layoffs.

    as_of = (year, month): the last month allowed. If JOLTS has not reached it,
    the latest month available before it is used, and reported.
    """
    res = {}
    for sector, series in jolts.items():
        row = {}
        for key, vals in series.items():
            avail = [k for k in vals if k <= tuple(as_of)]
            if not avail:
                continue
            end = max(avail)
            ttm = [vals[k] for k in _months_back(*end, 12) if k in vals]
            base = [v for (y, _), v in vals.items() if BASELINE_YEARS[0] <= y <= BASELINE_YEARS[1]]
            if len(ttm) < 12 or not base:
                continue
            row[key] = {"ttm_avg": round(sum(ttm) / 12, 3), "baseline_avg": round(sum(base) / len(base), 3),
                        "gap_pp": round(sum(ttm) / 12 - sum(base) / len(base), 3),
                        "window_end": f"{end[0]}-{end[1]:02d}"}
        res[sector] = row
    return res


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", default="2026-10")
    ap.add_argument("--jolts", default=DEFAULT_JOLTS)
    a = ap.parse_args()
    y, m = map(int, a.as_of.split("-"))
    for k, v in hires_gap(load_jolts(a.jolts), (y, m)).items():
        h, l = v.get("hires_rate", {}), v.get("layoffs_rate", {})
        print(f"{k:38s} hires {h.get('ttm_avg')} vs {h.get('baseline_avg')} gap {h.get('gap_pp'):+.2f} | "
              f"layoffs gap {l.get('gap_pp'):+.2f}")
