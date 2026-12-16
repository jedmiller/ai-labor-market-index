import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts", "validation"))
from score_track_record import verdict, annual_effect  # noqa: E402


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


if __name__ == "__main__":
    unittest.main()
