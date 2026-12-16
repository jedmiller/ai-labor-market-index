"""
Pick the newest vintage of a dated input file.

Collectors write one file per pull, named by date (bls_jolts_20261215.json,
bea_ai_investment_20261216.json, labor_market_impacts/2026_12/...). The model and
the scorer read the newest one, so a scheduled run picks up new data without a code
change. Every model run records the file it used in its manifest.

Older vintages are safe to read with newer files: the loaders cut each series at the
run's data month (JOLTS, BEA) or score a fixed window (CES).
"""
import glob
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _vintage(path):
    rel = os.path.relpath(path, ROOT)
    return ("".join(re.findall(r"\d+", rel)), rel)


def newest(pattern, fallback=None):
    """Newest file matching a glob pattern relative to the repo root, by the digits in its path."""
    found = glob.glob(os.path.join(ROOT, pattern))
    if not found:
        return os.path.join(ROOT, fallback) if fallback else os.path.join(ROOT, pattern)
    return max(found, key=_vintage)


def ces_sa():
    return newest("data/raw/bls/bls_ces_sa_*.json")


def jolts():
    return newest("data/raw/bls/bls_jolts_*.json")


def bea_investment():
    return newest("data/raw/bea/bea_ai_investment_*.json")


def exposure():
    return newest("data/raw/anthropic_index/labor_market_impacts/*/job_exposure.csv")


def oews():
    return newest("data/raw/bls/oews/oews_sector_detailed_*.csv")
