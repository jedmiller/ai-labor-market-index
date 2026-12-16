#!/usr/bin/env python3
"""
AI Labor Market Index, model v2.

One self-contained module for the Phase 2 model. It is built in STAGES so each
change in REFRESH_PLAN_2026.md can be switched on alone and its effect on the
headline logged (docs/CHANGELOG_MODEL.md):

  port   the October 2025 model (calculate_ai_impact.py + project_impact.py),
         ported formula for formula. On the same inputs it reproduces the
         legacy current impact and projections exactly. Nothing else.

  split  (plan change 1) reports two numbers that the legacy model merged:
         jobs_exposed = sector employment x Anthropic observed exposure share
         (weighted by BLS OEWS occupation employment, scripts/analysis/exposure.py),
         and net_employment_change = employment x net level (the old
         "jobs_affected"). Headline level unchanged by construction.

  lag    (plan change 2) displacement follows adoption by a lag (default 24
         months), and the linear maturity ramp is replaced by an S-curve
         offset by the lag. Maturity is read from the data date, never the
         clock. Static components become long-run potentials:
             level_s(t) = (-D_s + C_s) * A_s(t - lag) + demand_s
             A_s(t) = 1 / (1 + exp(-k_s * (t - MIDPOINT)))
         k_s = legacy adoption_speed x (1 + scenario implementation_acceleration).
         MIDPOINT = 2024.0, the middle of the legacy maturity function's
         "growth stage" (2023-2025), so the curve is not fitted to 2026.
         Scenarios scale the potential by (1 + adoption_growth) / 1.30, so the
         moderate potential equals the static components. Sector paths and
         the national path come from the same formula; national is the
         employment-weighted sum of sectors.

  manifest (plan change 6) every output carries model_version, data_vintage
         (latest BLS month, Economic Index release, exposure and OEWS files)
         and run_date. No effect on any number.

  hires  (plan change 3) the hiring channel. Each year's gross displacement
         increment (pp of employment, Nov to Nov) goes first through hires
         that don't happen, up to the sector's normal annual hires (12 x its
         2015-19 JOLTS monthly hires rate), and through layoffs only beyond
         that. No new parameter. The observed JOLTS hires and layoffs gaps
         (trailing 12 months vs 2015-19, as of the data month) are reported
         as inputs. Headline level unchanged.

  exposure (recalibration approved by Jed, 16 Dec 2026; not in the plan)
         each sector's displacement potential is set by its measured AI
         exposure instead of the generic legacy sector parameters:
             D_s = D_national x e_s / e_national
         D_national (the legacy employment-weighted potential) is unchanged,
         so this only reallocates displacement across sectors. Because
         D_national / e_national < 1, displacement can no longer exceed the
         jobs exposed. Creation and demand are unchanged.

  invest (plan change 4) AI capital-spending demand (scripts/analysis/investment.py):
         jobs supported by BEA data-center structures investment above its 2022
         level (Construction) and by computer investment x its marginal domestic
         share (Manufacturing; measures ~0). Observed as of the data month, then
         projected on the national adoption curve (unlagged):
             invest_s(t) = jobs_s / employment_s x A_nat(t) / A_nat(t_obs)
         Power structures and grid equipment are reported, not counted (AI share
         not identifiable). Clip bounds: the legacy demand clip [-0.2, 0.3] now
         applies to legacy demand + investment; it never binds (see changelog).

Later stages are added one commit at a time. `--stage X` runs every stage up to
and including X.

Inputs (all files, no network, no system clock):
  --employment  employment_stats_YYYYMM.json from process_employment.py
  --job-trends  job_trends_YYYYMM.json from process_anthropic_index_v2/v3.py
  --year/--month  the data month the run stands for

Outputs in --out-dir, same schema as the legacy files so the scorer and the
dashboard can read them:
  ai_labor_impact_latest.json, ai_impact_projections_full_latest.json
"""
import argparse
from datetime import date
import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

STAGES = ["port", "split", "lag", "manifest", "hires", "exposure", "invest"]
MODEL_VERSION = "2.0.0"
LAG_MONTHS = 24
S_CURVE_MIDPOINT = 2024.0
NATIONAL = "Total Nonfarm"
PROJECTION_YEARS = 5

# ----------------------------------------------------------------------------
# Legacy parameters, copied from calculate_ai_impact.py / project_impact.py.
# ----------------------------------------------------------------------------
INDUSTRY_PARAMS = {
    "Information": {"weight": 2.0, "adoption_ceiling": 0.95, "adoption_speed": 1.5, "displacement_factor": 0.6},
    "Professional and Business Services": {"weight": 1.5, "adoption_ceiling": 0.85, "adoption_speed": 1.2, "displacement_factor": 0.5},
    "Financial Activities": {"weight": 1.2, "adoption_ceiling": 0.85, "adoption_speed": 1.3, "displacement_factor": 0.6},
    "Education and Health Services": {"weight": 1.0, "adoption_ceiling": 0.75, "adoption_speed": 0.7, "displacement_factor": 0.3},
    "Manufacturing": {"weight": 1.0, "adoption_ceiling": 0.80, "adoption_speed": 1.0, "displacement_factor": 0.8},
    "Trade, Transportation, and Utilities": {"weight": 0.8, "adoption_ceiling": 0.70, "adoption_speed": 1.2, "displacement_factor": 0.7},
    "Leisure and Hospitality": {"weight": 0.5, "adoption_ceiling": 0.65, "adoption_speed": 0.8, "displacement_factor": 0.7},
    "Construction": {"weight": 0.5, "adoption_ceiling": 0.60, "adoption_speed": 0.7, "displacement_factor": 0.6},
    "Mining and Logging": {"weight": 0.4, "adoption_ceiling": 0.55, "adoption_speed": 0.6, "displacement_factor": 0.5},
    "Other Services": {"weight": 0.6, "adoption_ceiling": 0.65, "adoption_speed": 0.8, "displacement_factor": 0.5},
    "Government": {"weight": 0.7, "adoption_ceiling": 0.60, "adoption_speed": 0.5, "displacement_factor": 0.4},
    NATIONAL: {"weight": 1.0, "adoption_ceiling": 0.75, "adoption_speed": 1.0, "displacement_factor": 0.6},
}
DEFAULTS = {"implementation_rate": 0.12, "efficiency_factor": 0.5, "adoption_rate": 0.3,
            "capacity_utilization": 0.7, "productivity_gain": 0.15, "labor_share": 0.6,
            "elasticity_factor": 0.1, "ai_job_ratio": 0.03}
CAPACITY_DEFAULTS = {
    "Information": 0.4, "Professional and Business Services": 0.5, "Financial Activities": 0.6,
    "Education and Health Services": 0.7, "Manufacturing": 0.8, "Trade, Transportation, and Utilities": 0.7,
    "Leisure and Hospitality": 0.8, "Construction": 0.8, "Mining and Logging": 0.9, "Other Services": 0.7,
    "Government": 0.8, NATIONAL: 0.7,
}
ELASTICITY = {
    "Manufacturing": -0.3, "Information": 0.1, "Professional and Business Services": 0.2,
    "Financial Activities": 0.1, "Education and Health Services": 0.2,
    "Trade, Transportation, and Utilities": -0.1, "Leisure and Hospitality": 0.15, "Construction": -0.2,
    "Mining and Logging": -0.4, "Other Services": 0.1, "Government": 0.05, NATIONAL: 0.1,
}
CLIP = {"displacement": (0, 0.8), "creation": (0, 0.5), "demand": (-0.2, 0.3)}
SCENARIOS = {
    "conservative": {"adoption_growth": 0.15, "efficiency_improvement": 0.05, "implementation_acceleration": 0.10},
    "moderate": {"adoption_growth": 0.30, "efficiency_improvement": 0.10, "implementation_acceleration": 0.20},
    "aggressive": {"adoption_growth": 0.50, "efficiency_improvement": 0.15, "implementation_acceleration": 0.35},
}
# project_impact.get_sector_param: matched by exact name, then by substring, in this order.
LEGACY_SECTOR_PARAMS = {
    "Information": (0.95, 1.5), "Professional and Business Services": (0.85, 1.2),
    "Financial Activities": (0.85, 1.3), "Healthcare": (0.75, 0.7), "Education": (0.70, 0.6),
    "Manufacturing": (0.80, 1.0), "Retail": (0.70, 1.2), "Government": (0.60, 0.5),
}


def clip(x, bounds):
    return min(max(x, bounds[0]), bounds[1])


def employment_of(d):
    return d.get("current") or d.get("current_employment") or d.get("employment") or 0


def legacy_maturity(year):
    """calculate_ai_impact.calculate_market_maturity, with the clock replaced by the year passed in."""
    years = year - 2020
    return 0.2 if years <= 2 else (0.5 if years <= 5 else 0.8)


# ----------------------------------------------------------------------------
# Current level (calculate_ai_impact.calculate_net_impact, fallback path)
# ----------------------------------------------------------------------------
def capacity_utilization(industry, d):
    # Legacy defect, kept in the port: `previous` falls back to the CURRENT value
    # (employment_stats files have no "previous" key), so growth is always 0 and
    # utilization is always 0.7. year_ago_employment is never reached.
    cur = employment_of(d)
    prev = d.get("previous", cur) or d.get("year_ago_employment") or cur
    if prev > 0:
        g = (cur - prev) / prev
        return 0.3 if g > 0.05 else 0.5 if g > 0.02 else 0.7 if g > -0.02 else 0.9
    return CAPACITY_DEFAULTS.get(industry, DEFAULTS["capacity_utilization"])


def rates_from_job_trends(job_trends, industries):
    """Automation/augmentation % by industry, as the legacy fallback reads them."""
    auto, aug = {}, {}
    if "industry_impacts" in job_trends:
        for ind, v in job_trends["industry_impacts"].items():
            auto[ind], aug[ind] = v.get("automation_rate", 50.0), v.get("augmentation_rate", 50.0)
    elif "statistics" in job_trends:
        a = job_trends["statistics"].get("average_automation_rate", 0)
        g = job_trends["statistics"].get("average_augmentation_rate", 0)
        if a > 0 or g > 0:
            auto = {i: a for i in industries}
            aug = {i: g for i in industries}
    return {i: (auto.get(i, 30), aug.get(i, 70)) for i in industries}


def components_by_industry(industries, job_trends):
    rates = rates_from_job_trends(job_trends, industries)
    out = {}
    for ind, d in industries.items():
        p = INDUSTRY_PARAMS.get(ind, {})
        a_pct, g_pct = rates[ind]
        a = a_pct / 100 if a_pct > 1 else a_pct
        g = g_pct / 100 if g_pct > 1 else g_pct
        pure_auto = a * p.get("displacement_factor", 0.6) * DEFAULTS["implementation_rate"]
        cap_aug = g * DEFAULTS["efficiency_factor"] * DEFAULTS["adoption_rate"] * capacity_utilization(ind, d)
        disp = clip(pure_auto + cap_aug, CLIP["displacement"])
        creation = clip(DEFAULTS["ai_job_ratio"] * p.get("weight", 1.0), CLIP["creation"])
        demand = clip(DEFAULTS["productivity_gain"] * p.get("weight", 1.0) * DEFAULTS["labor_share"]
                      * ELASTICITY.get(ind, DEFAULTS["elasticity_factor"]), CLIP["demand"])
        out[ind] = {"displacement": disp, "creation": creation, "demand": demand,
                    "automation_rate": a, "augmentation_rate": g,
                    "pure_automation": pure_auto, "capacity_augmentation": cap_aug}
    return out


def weighted(industries, values):
    emp = {k: employment_of(v) for k, v in industries.items() if k != NATIONAL}
    tot = sum(emp.values())
    return sum(values[k] * e for k, e in emp.items()) / tot if tot else 0.0


def current_impact(industries, comps, maturity, momentum=1.0):
    m = maturity * momentum
    by_ind = {}
    for ind, d in industries.items():
        c = comps[ind]
        emp = employment_of(d) * 1000
        level = -c["displacement"] + c["creation"] * m + c["demand"]
        by_ind[ind] = {
            "impact": level,
            "net_employment_change": int(emp * level),
            "jobs_affected": int(emp * level),  # legacy name for the same number
            "jobs_displaced": int(emp * c["displacement"]),
            "jobs_created": int(emp * c["creation"] * m),
            "jobs_demand_effect": int(emp * c["demand"]),
            "components": {"displacement_effect": -c["displacement"],
                           "creation_effect": c["creation"] * m, "demand_effect": c["demand"]},
        }
    nf = {k: v for k, v in by_ind.items() if k != NATIONAL}
    total_k = sum(employment_of(industries[k]) for k in nf)
    return {
        "total_impact": weighted(industries, {k: v["impact"] for k, v in by_ind.items()}),
        "net_employment_change": sum(v["net_employment_change"] for v in nf.values()),
        "jobs_affected": sum(v["jobs_affected"] for v in nf.values()),
        "jobs_displaced": sum(v["jobs_displaced"] for v in nf.values()),
        "jobs_created": sum(v["jobs_created"] for v in nf.values()),
        "jobs_demand_effect": sum(v["jobs_demand_effect"] for v in nf.values()),
        "total_employment": total_k * 1000,
        "total_employment_thousands": total_k,
        "by_industry": by_ind,
        "components": {
            "displacement_effect": -weighted(industries, {k: c["displacement"] for k, c in comps.items()}),
            "creation_effect": weighted(industries, {k: c["creation"] for k, c in comps.items()}),
            "market_maturity": maturity, "adjusted_market_maturity": m,
            "demand_effect": weighted(industries, {k: c["demand"] for k, c in comps.items()}),
            "momentum_factor": momentum,
        },
    }


# ----------------------------------------------------------------------------
# Projections (project_impact.py)
# ----------------------------------------------------------------------------
def legacy_national_path(components, data_year, scenario):
    s = SCENARIOS[scenario]
    D = abs(components["displacement_effect"])
    C, M, Dm = components["creation_effect"], components["market_maturity"], components["demand_effect"]
    evo = {k: [] for k in ("market_maturity", "displacement_effect", "creation_effect", "demand_effect")}
    path = {}
    for y in range(1, PROJECTION_YEARS + 1):
        m = min(1.0, M + 0.1 * y)
        d = min(0.8, D * (1 + s["implementation_acceleration"] * (1 - 0.1 * y)))
        c = min(0.5, C * (1 + s["adoption_growth"] * y))
        dm = min(0.3, Dm * (1 + s["efficiency_improvement"] * y))
        for k, v in zip(evo, (m, d, c, dm)):
            evo[k].append(v)
        path[str(data_year + y)] = (1 - d + c * m + dm) - 1
    return path, evo


def _legacy_sector_param(sector):
    if sector in LEGACY_SECTOR_PARAMS:
        return LEGACY_SECTOR_PARAMS[sector]
    sl = sector.lower()
    ceiling = speed = None
    for key, (c, k) in LEGACY_SECTOR_PARAMS.items():
        if key.lower() in sl or sl in key.lower():
            ceiling = c if ceiling is None else ceiling
            speed = k if speed is None else speed
    return (ceiling if ceiling is not None else 0.8, speed if speed is not None else 1.0)


def _legacy_variation(sector, year):
    if sector == "Information" or "Technology" in sector:
        return 1.0 + (0.1 * math.sin(year * 0.5)) if year <= 3 else 1.0
    if sector == "Government":
        return 0.8 if year % 2 == 0 else 1.2
    if "Healthcare" in sector or "Health" in sector:
        return 0.7 if year in (2, 4) else 1.0
    if "Manufacturing" in sector:
        return 1.0 + (0.15 * math.cos(year * math.pi / 3))
    if "Financial" in sector or "Finance" in sector:
        return 1.3 if year == 2 else (0.9 if year == 4 else 1.0)
    if "Education" in sector:
        return 1.2 if year % 2 == 1 else 0.8
    return 1.0


def legacy_sector_paths(by_industry, data_year, scenario):
    s = SCENARIOS[scenario]
    out = {}
    for sector, d in by_industry.items():
        level = d["impact"]
        ceiling, speed = _legacy_sector_param(sector)
        ceiling = min(0.95, ceiling * (1 + s["adoption_growth"]))
        speed *= (1 + s["implementation_acceleration"])
        a0 = max(0.01, 0.3 + level)
        t0 = (1 / speed) * math.log((ceiling / a0) - 1)
        adj = 1 + (s["implementation_acceleration"] if level < 0 else s["adoption_growth"])
        yearly = {}
        for y in range(1, PROJECTION_YEARS + 1):
            a = min(ceiling, ceiling / (1 + math.exp(-speed * (y - t0))) * _legacy_variation(sector, y))
            v = level * (a / a0) ** 0.7 * adj
            yearly[str(data_year + y)] = {"central": v, "range": [v * 0.8, v * 1.2]}
        out[sector] = yearly
    return out


# ----------------------------------------------------------------------------
# Stage 'lag': S-curve adoption, displacement lagged behind it
# ----------------------------------------------------------------------------
def adoption(t, speed):
    return 1.0 / (1.0 + math.exp(-speed * (t - S_CURVE_MIDPOINT)))


def investment_level(c, t, inv_speed):
    if not c.get("invest_share") or inv_speed is None:
        return 0.0
    return c["invest_share"] * adoption(t, inv_speed) / adoption(c["invest_t_obs"], inv_speed)


def lagged_level(c, speed, t, lag_years, potential_scale=1.0, inv_speed=None):
    a = adoption(t - lag_years, speed)
    demand = clip(c["demand"] + investment_level(c, t, inv_speed), CLIP["demand"])
    return (-c["displacement"] + c["creation"]) * potential_scale * a + demand, a


def lag_paths(industries, comps, year, month, lag_months, scenario):
    """Level paths at the data month of each year, plus Nov-to-Nov annual effects."""
    s = SCENARIOS[scenario]
    scale = (1 + s["adoption_growth"]) / (1 + SCENARIOS["moderate"]["adoption_growth"])
    lag = lag_months / 12.0
    t_data = year + (month - 0.5) / 12
    years = list(range(year, year + PROJECTION_YEARS + 1))
    sectors, nov = {}, {}
    inv_speed = INDUSTRY_PARAMS[NATIONAL]["adoption_speed"] * (1 + s["implementation_acceleration"])
    for ind in industries:
        speed = INDUSTRY_PARAMS.get(ind, INDUSTRY_PARAMS[NATIONAL])["adoption_speed"] \
            * (1 + s["implementation_acceleration"])
        sectors[ind] = {y: lagged_level(comps[ind], speed, t_data + (y - year), lag, scale, inv_speed)
                        for y in years}
        nov[ind] = {y: lagged_level(comps[ind], speed, y + 10.5 / 12, lag, scale, inv_speed)[0]
                    for y in [year - 1] + years}
    w = {k: employment_of(v) for k, v in industries.items() if k != NATIONAL}
    tot = sum(w.values())
    national = {y: sum(sectors[k][y][0] * w[k] for k in w) / tot for y in years}
    nat_nov = {y: sum(nov[k][y] * w[k] for k in w) / tot for y in [year - 1] + years}
    maturity = {y: sum(sectors[k][y][1] * w[k] for k in w) / tot for y in years}
    annual = {k: {str(y): v[y] - v[y - 1] for y in years} for k, v in nov.items() if k != NATIONAL}
    annual[NATIONAL] = {str(y): nat_nov[y] - nat_nov[y - 1] for y in years}
    return sectors, national, maturity, annual


def lag_run(impact, industries, comps, year, month, lag_months):
    """Rebuild the current level and all projections from the lagged S-curve."""
    sectors, national, maturity, annual = lag_paths(industries, comps, year, month, lag_months, "moderate")
    for ind, row in impact["by_industry"].items():
        level, a = sectors[ind][year]
        c, emp = comps[ind], employment_of(industries[ind]) * 1000
        inv_speed = INDUSTRY_PARAMS[NATIONAL]["adoption_speed"] * (1 + SCENARIOS["moderate"]["implementation_acceleration"])
        inv = investment_level(c, year + (month - 0.5) / 12, inv_speed)
        row.update({
            "impact": level, "net_employment_change": int(emp * level), "jobs_affected": int(emp * level),
            "jobs_displaced": int(emp * c["displacement"] * a), "jobs_created": int(emp * c["creation"] * a),
            "jobs_demand_effect": int(emp * (c["demand"] + inv)), "jobs_investment": int(emp * inv), "maturity": a,
            "components": {"displacement_effect": -c["displacement"] * a, "creation_effect": c["creation"] * a,
                           "demand_effect": c["demand"], "investment_effect": inv},
            "potential": {"displacement": c["displacement"], "creation": c["creation"], "demand": c["demand"]},
        })
    nf = {k: v for k, v in impact["by_industry"].items() if k != NATIONAL}
    impact["total_impact"] = national[year]
    for k in ("net_employment_change", "jobs_affected", "jobs_displaced", "jobs_created", "jobs_demand_effect"):
        impact[k] = sum(v[k] for v in nf.values())
    if "headline" in impact:
        impact["headline"].update(net_employment_change=impact["net_employment_change"],
                                  net_level_pct=impact["total_impact"] * 100)
    impact["components"].update(market_maturity=maturity[year], adjusted_market_maturity=maturity[year],
                                displacement_effect=-impact["jobs_displaced"] / impact["total_employment"],
                                creation_effect_realized=impact["jobs_created"] / impact["total_employment"])
    impact["lag"] = {"lag_months": lag_months, "s_curve_midpoint": S_CURVE_MIDPOINT,
                     "maturity_basis": "data date", "annual_effect_nov": annual}

    scenarios = {}
    for sc in SCENARIOS:
        sec, nat, mat, ann = lag_paths(industries, comps, year, month, lag_months, sc)
        future = [y for y in sorted(nat) if y > year]
        scenarios[sc] = {
            "central_projections": {str(y): nat[y] for y in future},
            "component_evolution": {"market_maturity": [mat[y] for y in future]},
            "industry_projections": {
                ind: {str(y): {"central": v[y][0], "range": [v[y][0] * 0.8, v[y][0] * 1.2]} for y in future}
                for ind, v in sec.items()},
            "annual_effect_nov": ann,
        }
    projections = {"base_impact_date": impact["date"], "projection_years": PROJECTION_YEARS,
                   "lag_months": lag_months, "scenarios": scenarios}
    return impact, projections


# ----------------------------------------------------------------------------
# Run
# ----------------------------------------------------------------------------
def load_exposure(exposure):
    if exposure is None:
        from exposure import supersector_exposure
        exposure = supersector_exposure()
    return exposure


def exposure_displacement(comps, industries, exposure):
    """Stage 'exposure': D_s = D_national x e_s / e_national (employment-weighted with this run's employment)."""
    d_nat = weighted(industries, {k: c["displacement"] for k, c in comps.items()})
    shares = {k: exposure[k]["exposure_share"] for k in industries if k in exposure}
    e_nat = weighted(industries, shares)
    out = {}
    for k, c in comps.items():
        c = dict(c)
        c["legacy_displacement"] = c["displacement"]
        c["displacement"] = d_nat if k == NATIONAL else d_nat * shares[k] / e_nat
        out[k] = c
    return out


def add_investment(comps, industries, year, month, invest=None):
    """Stage 'invest': attach the investment-supported job share and its observation time."""
    from investment import channels
    ch, notes = invest if invest is not None else channels(year, month)
    out = {k: dict(v) for k, v in comps.items()}
    total_jobs = 0.0
    for sector, v in ch.items():
        if sector not in out:
            continue
        y, q = int(v["through"][:4]), int(v["through"][-1])
        emp = employment_of(industries[sector]) * 1000
        out[sector]["invest_share"] = v["jobs"] / emp if emp else 0.0
        out[sector]["invest_t_obs"] = y + (3 * q - 6) / 12  # middle of the trailing four quarters
        total_jobs += v["jobs"]
    if NATIONAL in out and NATIONAL in industries:
        out[NATIONAL]["invest_share"] = total_jobs / (employment_of(industries[NATIONAL]) * 1000)
        out[NATIONAL]["invest_t_obs"] = next((c["invest_t_obs"] for c in out.values() if c.get("invest_t_obs")), None)
    return out, {"counted": ch, "not_counted": notes}


def model_components(industries, job_trends, stage, exposure=None, year=None, month=None, invest=None):
    comps = components_by_industry(industries, job_trends)
    if on(stage, "exposure"):
        comps = exposure_displacement(comps, industries, load_exposure(exposure))
    if on(stage, "invest"):
        comps, _ = add_investment(comps, industries, year, month, invest)
    return comps


def on(stage, name):
    return STAGES.index(stage) >= STAGES.index(name)


def add_exposure(impact, industries, exposure):
    """Stage 'split': jobs_exposed next to net_employment_change, by sector and in total."""
    total = 0
    for ind, row in impact["by_industry"].items():
        share = exposure.get(ind, {}).get("exposure_share")
        row["exposure_share"] = share
        row["jobs_exposed"] = None if share is None else int(employment_of(industries[ind]) * 1000 * share)
        if ind != NATIONAL and row["jobs_exposed"] is not None:
            total += row["jobs_exposed"]
    impact["jobs_exposed"] = total
    impact["exposure_share"] = total / impact["total_employment"] if impact["total_employment"] else None
    impact["headline"] = {
        "jobs_exposed": total,
        "net_employment_change": impact["net_employment_change"],
        "net_level_pct": impact["total_impact"] * 100,
        "definitions": {
            "jobs_exposed": "Jobs in tasks Claude is observed performing: sector employment x employment-weighted "
                            "Anthropic observed exposure (job_exposure.csv) over BLS OEWS occupations. Not a loss estimate.",
            "net_employment_change": "Modelled jobs relative to a no-AI world: displacement offset by creation and demand.",
        },
    }
    impact["jobs_affected_note"] = "Deprecated: same number as net_employment_change. Kept for the current dashboard."


def build_manifest(employment, job_trends, stage, lag_months, run_date):
    from exposure import EXPOSURE_FILE, OEWS_FILE
    extra = {}
    if on(stage, "hires"):
        from hiring import DEFAULT_JOLTS
        extra["jolts_file"] = os.path.relpath(DEFAULT_JOLTS, ROOT_DIR)
    if on(stage, "invest"):
        from investment import DEFAULT_BEA
        extra["bea_file"] = os.path.relpath(DEFAULT_BEA, ROOT_DIR)
    nf = employment["industries"].get(NATIONAL, {})
    aei = job_trends.get("source_release") or job_trends.get("source_period")
    return {
        "model_version": f"{MODEL_VERSION}+{stage}",
        "model_stages": STAGES[: STAGES.index(stage) + 1],
        "parameters": {"lag_months": lag_months, "s_curve_midpoint": S_CURVE_MIDPOINT},
        "data_vintage": {
            "bls_ces_latest_month": nf.get("current_period"),
            "economic_index_release": aei,
            "economic_index_source": job_trends.get("source"),
            "exposure_file": os.path.relpath(EXPOSURE_FILE, ROOT_DIR),
            "oews_file": os.path.relpath(OEWS_FILE, ROOT_DIR),
            **extra,
        },
        "run_date": run_date,
    }


def hiring_channel(industries, comps, year, month, lag_months, jolts):
    """Stage 'hires': split each year's gross displacement increment into hires not made vs layoffs."""
    from hiring import hires_gap
    observed = hires_gap(jolts, (year, month))
    base_gap = hires_gap(jolts, (2019, 12))  # only for the 2015-19 baseline rate
    s = SCENARIOS["moderate"]
    lag = lag_months / 12.0
    out = {}
    for ind in industries:
        speed = INDUSTRY_PARAMS.get(ind, INDUSTRY_PARAMS[NATIONAL])["adoption_speed"] * (1 + s["implementation_acceleration"])
        base_rate = base_gap.get(ind, {}).get("hires_rate", {}).get("baseline_avg")
        yearly = {}
        for y in range(year, year + PROJECTION_YEARS + 1):
            t1, t0 = y + 10.5 / 12, y - 1 + 10.5 / 12
            d = comps[ind]["displacement"] * (adoption(t1 - lag, speed) - adoption(t0 - lag, speed)) * 100
            if base_rate is None:
                yearly[str(y)] = {"displacement_increment_pp": round(d, 4)}
                continue
            annual_hires = 12 * base_rate
            via_h = min(d, annual_hires)
            yearly[str(y)] = {"displacement_increment_pp": round(d, 4), "annual_hires_pp": round(annual_hires, 2),
                              "via_hires_pp": round(via_h, 4), "via_layoffs_pp": round(d - via_h, 4),
                              "predicted_hires_rate_cut_pp_per_month": round(via_h / 12, 4)}
        out[ind] = {"by_year": yearly, "observed_as_of_data_month": observed.get(ind, {})}
    return out


def run(employment, job_trends, year, month, stage="port", clock_year=None, exposure=None,
        lag_months=LAG_MONTHS, run_date=None, jolts=None, invest=None):
    impact, projections = _run(employment, job_trends, year, month, stage, clock_year, exposure, lag_months, invest)
    if on(stage, "invest"):
        from investment import channels
        ch, notes = invest if invest is not None else channels(year, month)
        impact["investment_demand"] = {
            "counted": {k: {**v, "jobs": int(v["jobs"])} for k, v in ch.items()}, "not_counted": notes,
            "projection": "observed share x A_nat(t) / A_nat(t_obs): capex follows the national adoption curve"}
    if on(stage, "hires"):
        if jolts is None:
            from hiring import load_jolts
            jolts = load_jolts()
        comps = model_components(employment["industries"], job_trends, stage, exposure, year, month, invest)
        ch = hiring_channel(employment["industries"], comps, year, month, lag_months, jolts)
        impact["hiring_channel"] = {
            "method": "Gross displacement goes first through hires not made, up to 12 x the 2015-19 monthly hires "
                      "rate; any remainder through layoffs. Observed gaps: trailing-12-month JOLTS rate minus "
                      "2015-19 average, as of the data month. Lower hiring is partly offset by lower quits, so the "
                      "observed hires gap is not a net employment effect.",
            "by_industry": ch}
    if on(stage, "manifest"):
        m = build_manifest(employment, job_trends, stage, lag_months, run_date)
        impact["manifest"] = projections["manifest"] = m
    return impact, projections


def _run(employment, job_trends, year, month, stage, clock_year, exposure, lag_months, invest=None):
    if stage not in STAGES:
        raise ValueError(f"unknown stage {stage}; known: {STAGES}")
    industries = employment["industries"]
    if on(stage, "split"):
        exposure = load_exposure(exposure)
    comps = model_components(industries, job_trends, stage, exposure, year, month, invest)
    # Legacy maturity read the system clock. The port takes the year explicitly
    # (default: the data year) so a historical run can be reproduced.
    impact = current_impact(industries, comps, legacy_maturity(clock_year or year))
    impact["date"] = f"{year}-{month:02d}"
    impact["model"] = {"stage": stage, "stages_on": STAGES[: STAGES.index(stage) + 1]}
    if on(stage, "split"):
        add_exposure(impact, industries, exposure)

    if on(stage, "lag"):
        return lag_run(impact, industries, comps, year, month, lag_months)

    scenarios = {}
    for sc in SCENARIOS:
        path, evo = legacy_national_path(impact["components"], year, sc)
        scenarios[sc] = {"central_projections": path, "component_evolution": evo,
                         "industry_projections": legacy_sector_paths(impact["by_industry"], year, sc)}
    projections = {"base_impact_date": impact["date"], "projection_years": PROJECTION_YEARS,
                   "scenarios": scenarios}
    return impact, projections


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--employment", required=True)
    ap.add_argument("--job-trends", required=True)
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--month", type=int, required=True)
    ap.add_argument("--stage", default=STAGES[-1], choices=STAGES)
    ap.add_argument("--clock-year", type=int, help="port only: the year the legacy clock-based maturity reads")
    ap.add_argument("--lag-months", type=int, default=LAG_MONTHS)
    ap.add_argument("--run-date", default=date.today().isoformat(),
                    help="recorded in the manifest only; never used in a calculation")
    ap.add_argument("--out-dir", required=True)
    a = ap.parse_args()
    impact, projections = run(json.load(open(a.employment)), json.load(open(a.job_trends)),
                              a.year, a.month, a.stage, a.clock_year,
                              lag_months=a.lag_months, run_date=a.run_date)
    os.makedirs(a.out_dir, exist_ok=True)
    for name, obj in (("ai_labor_impact_latest.json", impact),
                      ("ai_impact_projections_full_latest.json", projections)):
        with open(os.path.join(a.out_dir, name), "w") as f:
            json.dump(obj, f, indent=2)
    mod = projections["scenarios"]["moderate"]["central_projections"]
    if "jobs_exposed" in impact:
        print(f"[{a.stage}] jobs exposed {impact['jobs_exposed']/1e6:.1f}M ({impact['exposure_share']:.1%}); "
              f"net change {impact['net_employment_change']/1e6:.2f}M")
    print(f"[{a.stage}] current {impact['total_impact']*100:.2f}%  moderate "
          + "  ".join(f"{y} {v*100:.2f}%" for y, v in mod.items()))


if __name__ == "__main__":
    main()
