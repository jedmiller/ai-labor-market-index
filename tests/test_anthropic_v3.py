"""
Tests for process_anthropic_index_v3.py.

The key test replays the raw August 2025 release through v3's derivation (mapping choices A1/A2)
and checks it reproduces the enriched values the October 2025 model used. If this fails, v3 no
longer measures 2026 data with the same yardstick as the baseline.
Runs offline: uses committed files under data/raw/anthropic_index/reference/.
"""
import os
import sys
import unittest

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts", "processing"))

from process_anthropic_index_v3 import (  # noqa: E402
    automation_from_counts, derive_raw_facet, load_onet_lookup, soc_from_tasks)

REF = os.path.join(ROOT, "data", "raw", "anthropic_index", "reference")


class TestAugust2025Reproduction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.task_soc, cls.names = load_onet_lookup(REF)
        df = pd.read_csv(os.path.join(REF, "aei_raw_claude_ai_2025-08_us_subset.csv"),
                         keep_default_na=False, na_values=[""], dtype={"cluster_name": str})
        cls.soc, cls.rates, _, _, _, _, cls.diag = derive_raw_facet(df, cls.task_soc, cls.names)

    def test_automation_matches_enriched_release(self):
        self.assertAlmostEqual(self.rates["automation_pct"], 49.07382312471334, places=9)

    def test_soc_shares_match_enriched_release(self):
        expected = {  # anthropic_index_2025_08_by_facet.json, soc_occupation, geo USA
            "Computer and Mathematical": 26.10597212974185,
            "not_classified": 17.12071203767132,
            "Educational Instruction and Library": 10.65038586271814,
            "Construction and Extraction": 0.1322136687855978,
            "Legal": 0.46945433119524,
        }
        for group, value in expected.items():
            self.assertAlmostEqual(self.soc[group]["soc_pct"], value, places=9, msg=group)
        self.assertEqual(len(self.soc), 23)
        self.assertEqual(self.diag["unmapped_tasks"], 0)


class TestRecipeRules(unittest.TestCase):
    def test_none_and_not_classified_excluded_from_automation(self):
        collab = pd.DataFrame({"cluster_name": ["directive", "feedback loop", "validation", "task iteration",
                                                "learning", "none", "not_classified"],
                               "value": [30, 10, 5, 25, 30, 900, 900]})
        self.assertAlmostEqual(automation_from_counts(collab)["automation_pct"], 40.0)

    def test_none_tasks_pooled_into_not_classified(self):
        task_soc = pd.DataFrame({"task_normalized": ["write code"], "soc_major_group": ["15"]})
        tasks = pd.DataFrame({"cluster_name": ["Write code", "none", "not_classified"], "value": [60, 30, 10]})
        soc, diag = soc_from_tasks(tasks, task_soc, {"15": "Computer and Mathematical"})
        self.assertAlmostEqual(soc["Computer and Mathematical"]["soc_pct"], 60.0)
        self.assertAlmostEqual(soc["not_classified"]["soc_pct"], 40.0)
        self.assertEqual(diag["unmapped_tasks"], 0)


if __name__ == "__main__":
    unittest.main()
