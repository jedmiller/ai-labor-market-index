#!/usr/bin/env python3
"""
AI investment demand (plan change 4).

Jobs supported in a producing sector by AI capital spending above its pre-AI level:
    jobs = excess spending x domestic share x labor_share / compensation per FTE
- excess spending: average of the last four quarters published by the data month
  (BEA quarterly, annual rates) minus the 2022 annual level. 2022 is the last
  year before generative AI (ChatGPT, Nov 2022).
- labor_share: the legacy model's DEFAULTS["labor_share"] = 0.6 (an existing
  parameter). It approximates the labor income generated per dollar along the
  whole supply chain, all credited to the producing sector, so it is an upper
  bound for that sector.
- compensation per FTE: BEA Table 6.6D, latest year before the data year ends.

Channels:
  Construction   data-center structures (LA001282). Wholly AI, used.
  Manufacturing  computers and peripherals (B935RC) x marginal domestic share,
                 1 - (change in net imports of computers / change in investment),
                 floored at 0. Used (it measures about zero: the boom was imported).
  Not attributed: power structures (W028RC, Utilities/Construction) and
                 electrical transmission apparatus (C276RC, Manufacturing).
                 Both grew, but these data can't separate AI demand from grid and
                 clean-energy investment, so they are reported, not counted.
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts", "utils"))
import latest_inputs  # noqa: E402

DEFAULT_BEA = latest_inputs.bea_investment()  # newest pull; published_quarters() cuts at the data month
BASE_YEAR = "2022"
LABOR_SHARE = 0.6  # legacy DEFAULTS["labor_share"]


def published_quarters(series, year, month):
    """Quarters whose advance estimate was out by the data month (about one month after quarter end)."""
    last_q_end = month - 1  # e.g. data month 8 -> quarters ending by July -> Q2
    cutoff = (year, (last_q_end // 3) if last_q_end >= 3 else 0)
    if cutoff[1] == 0:
        cutoff = (year - 1, 4)
    keys = []
    for k in series:
        y, q = int(k[:4]), int(k[-1])
        if (y, q) <= cutoff:
            keys.append(k)
    return sorted(keys)


def ttm(series, year, month):
    keys = published_quarters(series, year, month)[-4:]
    return sum(series[k] for k in keys) / len(keys), keys[-1]


def comp_per_fte(annual, code, year):
    yrs = [y for y in annual[code] if int(y) < year] or list(annual[code])
    return annual[code][max(yrs)]


def channels(year, month, path=DEFAULT_BEA):
    d = json.load(open(path))
    q, a = d["quarterly"], d["annual"]
    out, notes = {}, {}

    dc, dc_q = ttm(q["LA001282"], year, month)
    dc_excess = dc - a["LA001282"][BASE_YEAR]
    comp_c = comp_per_fte(a, "N4412C", year)
    out["Construction"] = {"jobs": dc_excess * 1e6 * LABOR_SHARE / comp_c,
                           "channel": "data-center structures", "excess_usd_m": round(dc_excess),
                           "ttm_usd_m": round(dc), "through": dc_q, "comp_per_fte": comp_c}

    comp_i, comp_q = ttm(q["B935RC"], year, month)
    net_imp = {k: q["B852RC"][k] - q["B850RC"].get(k, 0) for k in q["B852RC"]}
    ni, _ = ttm(net_imp, year, month)
    ni_base = a["B852RC"][BASE_YEAR] - a["B850RC"][BASE_YEAR]
    d_inv = comp_i - a["B935RC"][BASE_YEAR]
    dom = max(0.0, 1 - (ni - ni_base) / d_inv) if d_inv > 0 else 0.0
    comp_m = comp_per_fte(a, "N4420C", year)
    out["Manufacturing"] = {"jobs": max(0.0, d_inv) * dom * 1e6 * LABOR_SHARE / comp_m,
                            "channel": "computers and peripherals x marginal domestic share",
                            "excess_usd_m": round(d_inv), "domestic_share": round(dom, 3),
                            "net_import_change_usd_m": round(ni - ni_base), "through": comp_q,
                            "comp_per_fte": comp_m}

    for code, label, sector in (("W028RC", "power structures", "Utilities (in TTU) / Construction"),
                                ("C276RC", "electrical transmission apparatus", "Manufacturing")):
        v, vq = ttm(q[code], year, month)
        notes[label] = {"sector": sector, "excess_over_2022_usd_m": round(v - a[code][BASE_YEAR]), "through": vq,
                        "counted": False,
                        "why": "AI share not identifiable from these data (grid and clean-energy investment also grew)"}
    return out, notes


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", default="2025-08")
    a = ap.parse_args()
    y, m = map(int, a.as_of.split("-"))
    ch, notes = channels(y, m)
    print(json.dumps({"counted": ch, "not_counted": notes}, indent=1))
