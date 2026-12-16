# scripts/analysis/exposure.py
"""
AI exposure by BLS supersector: what share of each sector's work AI can reach.

exposure_share(sector) = sum_o emp(sector, o) * observed_exposure(o) / sum_o emp(sector, o)

Sources
  observed_exposure(o): Anthropic, labor_market_impacts/2026_12/job_exposure.csv. Share of an
      occupation's tasks seen in real Claude usage (Anthropic's "observed exposure", Aug and Nov 2025
      usage, O*NET 27.2 crosswalk updated 15 Dec 2026). 756 detailed SOC occupations.
  emp(sector, o): BLS OEWS May 2025, national industry-specific, 2-digit NAICS sector x detailed
      occupation (data/raw/bls/oews/oews_sector_detailed_may2025.csv).

Choices
  1. OEWS codes with no exact exposure score (aggregated codes such as 31-1120) take the mean score
     of Anthropic codes in the same broad occupation (first 6 characters, e.g. "31-112"), else the
     same minor group (first 5, e.g. "31-11"). Coverage: 90.4% of employment exact, 3.5% broad,
     6.1% minor, 0.03% unscored (excluded).
  2. OEWS cells suppressed as "**" are excluded.
  3. NAICS sectors -> CES supersectors as below. NAICS 11 (agriculture, mostly outside CES payrolls)
     is excluded; 22 (utilities) goes to Trade, Transportation, and Utilities; 99 (OEWS government)
     to Government. OEWS 61 is private education, so Education and Health is private-sector based.
  4. The score is unweighted by automation vs augmentation beyond what Anthropic's measure contains.
"""
import os
import sys

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "scripts", "utils"))
import latest_inputs  # noqa: E402

# Newest vintage on disk; each model run records the files it used in its manifest.
EXPOSURE_FILE = latest_inputs.exposure()
OEWS_FILE = latest_inputs.oews()

NAICS_TO_SUPERSECTOR = {
    "21": "Mining and Logging", "22": "Trade, Transportation, and Utilities", "23": "Construction",
    "31-33": "Manufacturing", "42": "Trade, Transportation, and Utilities",
    "44-45": "Trade, Transportation, and Utilities", "48-49": "Trade, Transportation, and Utilities",
    "51": "Information", "52": "Financial Activities", "53": "Financial Activities",
    "54": "Professional and Business Services", "55": "Professional and Business Services",
    "56": "Professional and Business Services", "61": "Education and Health Services",
    "62": "Education and Health Services", "71": "Leisure and Hospitality", "72": "Leisure and Hospitality",
    "81": "Other Services", "99": "Government",
}


def occupation_scores(exposure_file=EXPOSURE_FILE):
    e = pd.read_csv(exposure_file, dtype={"occ_code": str})
    return e[["occ_code", "observed_exposure"]]


def _score_lookup(codes, e):
    exact = dict(zip(e["occ_code"], e["observed_exposure"]))
    out = {}
    for c in codes:
        if c in exact:
            out[c] = (exact[c], "exact")
            continue
        for n, how in ((6, "broad"), (5, "minor")):
            sub = e[e["occ_code"].str[:n] == c[:n]]
            if len(sub):
                out[c] = (float(sub["observed_exposure"].mean()), how)
                break
        else:
            out[c] = (None, "unscored")
    return out


def supersector_exposure(exposure_file=EXPOSURE_FILE, oews_file=OEWS_FILE):
    """Return {supersector: {"exposure_share", "oews_employment", "coverage": {...}}} plus Total Nonfarm."""
    e = occupation_scores(exposure_file)
    o = pd.read_csv(oews_file, dtype=str)
    o["emp"] = pd.to_numeric(o["TOT_EMP"].str.replace(",", ""), errors="coerce")
    o = o[o["emp"].notna() & o["NAICS"].isin(NAICS_TO_SUPERSECTOR)].copy()
    o["supersector"] = o["NAICS"].map(NAICS_TO_SUPERSECTOR)
    lookup = _score_lookup(o["OCC_CODE"].unique(), e)
    o["score"] = o["OCC_CODE"].map(lambda c: lookup[c][0])
    o["how"] = o["OCC_CODE"].map(lambda c: lookup[c][1])
    scored = o[o["score"].notna()]

    result = {}
    for name, grp in list(o.groupby("supersector")) + [("Total Nonfarm", o)]:
        s = scored.loc[grp.index.intersection(scored.index)]
        result[name] = {
            "exposure_share": float((s["emp"] * s["score"]).sum() / s["emp"].sum()),
            "oews_employment": float(grp["emp"].sum()),
            "coverage": {k: float(grp.loc[grp["how"] == k, "emp"].sum() / grp["emp"].sum())
                         for k in ("exact", "broad", "minor", "unscored")},
        }
    return result


if __name__ == "__main__":
    for k, v in sorted(supersector_exposure().items(), key=lambda kv: -kv[1]["exposure_share"]):
        print(f"{k:40s} {v['exposure_share']:.3f}  (OEWS emp {v['oews_employment']/1e6:5.1f}M, exact {v['coverage']['exact']:.0%})")
