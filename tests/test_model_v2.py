"""model_v2 stage 'port' must reproduce the legacy model exactly."""
import json
import os
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "scripts", "analysis"))
import model_v2  # noqa: E402

BASE = os.path.join(ROOT, "data", "baselines", "2026-12-data-only")


def load(p):
    with open(p) as f:
        return json.load(f)


class TestPort(unittest.TestCase):
    def test_port_reproduces_legacy_on_nov_2026_data(self):
        impact, proj = model_v2.run(load(os.path.join(BASE, "employment_stats_202611.json")),
                                    load(os.path.join(BASE, "job_trends_202611.json")),
                                    2026, 11, stage="port", clock_year=2025)
        ref_i = load(os.path.join(BASE, "ai_labor_impact_latest.json"))
        ref_p = load(os.path.join(BASE, "ai_impact_projections_full_latest.json"))
        self.assertAlmostEqual(impact["total_impact"], ref_i["total_impact"], places=12)
        for sector, v in ref_i["by_industry"].items():
            self.assertAlmostEqual(impact["by_industry"][sector]["impact"], v["impact"], places=12)
        for sc, v in ref_p["scenarios"].items():
            for y, x in v["central_projections"].items():
                self.assertAlmostEqual(proj["scenarios"][sc]["central_projections"][y], x, places=12)
            for sector, yrs in v["industry_projections"].items():
                for y, cell in yrs.items():
                    self.assertAlmostEqual(proj["scenarios"][sc]["industry_projections"][sector][y]["central"],
                                           cell["central"], places=12)


if __name__ == "__main__":
    unittest.main()


class TestLag(unittest.TestCase):
    def setUp(self):
        inp = os.path.join(ROOT, "data", "model_inputs", "2025-08")
        self.emp = load(os.path.join(inp, "employment_stats_202508.json"))
        self.jt = load(os.path.join(inp, "job_trends_202508.json"))
        self.exp = {"Information": {"exposure_share": 0.3}}

    def test_maturity_reads_data_date_not_clock(self):
        a, _ = model_v2.run(self.emp, self.jt, 2025, 8, stage="lag", clock_year=2020, exposure=self.exp)
        b, _ = model_v2.run(self.emp, self.jt, 2025, 8, stage="lag", clock_year=2030, exposure=self.exp)
        self.assertEqual(a["total_impact"], b["total_impact"])

    def test_national_is_weighted_sum_of_sectors(self):
        _, p = model_v2.run(self.emp, self.jt, 2025, 8, stage="lag", exposure=self.exp)
        mod = p["scenarios"]["moderate"]
        w = {k: model_v2.employment_of(v) for k, v in self.emp["industries"].items() if k != "Total Nonfarm"}
        nat = sum(mod["industry_projections"][k]["2027"]["central"] * e for k, e in w.items()) / sum(w.values())
        self.assertAlmostEqual(mod["central_projections"]["2027"], nat, places=12)

    def test_longer_lag_delays_losses(self):
        a, _ = model_v2.run(self.emp, self.jt, 2025, 8, stage="lag", lag_months=18, exposure=self.exp)
        b, _ = model_v2.run(self.emp, self.jt, 2025, 8, stage="lag", lag_months=36, exposure=self.exp)
        self.assertLess(a["total_impact"], b["total_impact"])


class TestExposure(unittest.TestCase):
    def test_national_potential_unchanged_and_reallocated(self):
        inp = os.path.join(ROOT, "data", "model_inputs", "2025-08")
        emp = load(os.path.join(inp, "employment_stats_202508.json"))
        jt = load(os.path.join(inp, "job_trends_202508.json"))
        ind = emp["industries"]
        exp = {k: {"exposure_share": 0.3 if k == "Information" else 0.1} for k in ind}
        legacy = model_v2.components_by_industry(ind, jt)
        new = model_v2.model_components(ind, jt, "exposure", exp)
        w = lambda c: model_v2.weighted(ind, {k: v["displacement"] for k, v in c.items()})  # noqa: E731
        self.assertAlmostEqual(w(legacy), w(new), places=12)
        self.assertAlmostEqual(new["Information"]["displacement"] / new["Manufacturing"]["displacement"], 3.0)
