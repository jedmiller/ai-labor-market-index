# scripts/utils/run_with_clock.py
"""
Run a pipeline script with the system clock frozen at a given date.

Why: several analysis steps read datetime.now() (market maturity in calculate_ai_impact.py,
year labels in confidence_intervals.py). Without freezing the clock, rerunning the *same*
model on the *same* data in a later year changes the output. Freezing it lets the refresh
separate the data effect, the model effect and this calendar ("clock") effect.

Optional --seed N (before the date) seeds numpy and random, so the Monte Carlo step in
confidence_intervals.py is repeatable. It does not change any model logic.

Usage:
    python scripts/utils/run_with_clock.py 2025-10-16 scripts/analysis/calculate_ai_impact.py --year 2025 --month 8
    python scripts/utils/run_with_clock.py --seed 42 2025-10-16 scripts/analysis/confidence_intervals.py
"""
import os
import runpy
import sys

from freezegun import freeze_time


def main():
    args = sys.argv[1:]
    seed = None
    if args[:1] == ["--seed"]:
        seed, args = int(args[1]), args[2:]
    if len(args) < 2:
        print(__doc__)
        sys.exit(2)
    frozen_at, script, rest = args[0], args[1], args[2:]
    if seed is not None:
        import random

        import numpy as np
        random.seed(seed)
        np.random.seed(seed)
    sys.argv = [script] + rest
    sys.path.insert(0, os.path.dirname(os.path.abspath(script)))
    with freeze_time(frozen_at):
        runpy.run_path(script, run_name="__main__")


if __name__ == "__main__":
    main()
