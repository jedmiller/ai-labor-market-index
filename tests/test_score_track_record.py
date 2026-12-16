import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts", "validation"))
import json  # noqa: E402
import score_track_record as st  # noqa: E402
from score_track_record import verdict, annual_effect  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


class TestVerdict(unittest.TestCase):
    def test_hit_absolute_band(self):
        self.assertEqual(verdict(-0.4, 0.05), "Hit")

    def test_hit_relative_band(self):
        self.assertEqual(verdict(-6.2, -5.0), "Hit")

    def test_partial_needs_size_within_3x(self):
        self.assertEqual(verdict(-8.4, -3.0), "Partial")
        self.assertEqual(verdict(-12.5, -2.3), "Miss")

    def test_opposite_sign_is_miss(self):
        self.assertEqual(verdict(-2.0, 2.0), "Miss")

    def test_missing_is_not_scoreable(self):
        self.assertEqual(verdict(None, 1.0), "Not scoreable")

    def test_annual_effect_is_change_in_level(self):
        self.assertAlmostEqual(annual_effect({2025: -6.84, 2026: -8.48}, 2026), -1.64)
        self.assertIsNone(annual_effect({2026: -7.0, 2027: -7.5}, 2026))



class TestPerClaimYear(unittest.TestCase):
    """A December 2027 run must keep 2026 claims on 2026 data and score frozen claims on the frozen run."""

    @classmethod
    def setUpClass(cls):
        ces = st.load_ces(st.DEFAULT_CES)
        # Simulate Nov 2027: every sector grows 1% on Nov 2026.
        for s in ces.values():
            if (2026, 11) in s:
                s[(2027, 11)] = s[(2026, 11)] * 1.01
        cls.ces = ces
        cls.claims = json.load(open(st.DEFAULT_CLAIMS))["claims"]
        years = st.complete_years(ces)
        cls.acts = {y: st.actuals(ces, y) for y in years}
        cls.scored = st.score_run("baseline", os.path.join(ROOT, "data", "baselines", "2025-10"), False,
                               cls.claims, cls.acts, [], max(years))

    def row(self, cid):
        return next(r for r in self.scored["claims"] if r["id"] == cid)

    def test_complete_years(self):
        self.assertEqual(st.complete_years(self.ces), [2026, 2027])

    def test_2026_claim_still_scored_on_2026(self):
        r = self.row(4)  # Finance, 2026
        self.assertEqual(r["as_of"], "2026-11")
        self.assertEqual(r["observed_gap_pp"], self.acts[2026]["Financial Activities"]["gap_pp"])

    def test_frozen_claim_uses_frozen_run(self):
        r = self.row(18)  # Financial Activities, 2027, frozen at -2.14
        self.assertEqual(r["basis"], "frozen run vs trend")
        self.assertAlmostEqual(r["model_effect_pp"], -2.14, delta=0.006)
        self.assertEqual(r["frozen_on"], "2026-12-16")
        self.assertNotEqual(r["verdict"], "Too early")

    def test_2028_claim_too_early(self):
        self.assertEqual(self.row(13)["verdict"], "Too early")

    def test_table_uses_latest_year(self):
        self.assertEqual(self.scored["scored_year"], 2027)


if __name__ == "__main__":
    unittest.main()
