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
