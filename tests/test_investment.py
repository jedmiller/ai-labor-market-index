import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts", "analysis"))
from investment import published_quarters, channels  # noqa: E402

SERIES = {f"{y}Q{q}": 1.0 for y in (2024, 2025) for q in (1, 2, 3, 4)}


class TestInvestment(unittest.TestCase):
    def test_only_quarters_published_by_data_month(self):
        self.assertEqual(published_quarters(SERIES, 2025, 8)[-1], "2025Q2")
        self.assertEqual(published_quarters(SERIES, 2025, 11)[-1], "2025Q3")
        self.assertEqual(published_quarters(SERIES, 2025, 1)[-1], "2024Q4")

    def test_channels_on_committed_extract(self):
        ch, notes = channels(2025, 8)
        self.assertGreater(ch["Construction"]["jobs"], 0)
        self.assertGreaterEqual(ch["Manufacturing"]["domestic_share"], 0)
        self.assertFalse(any(n["counted"] for n in notes.values()))
