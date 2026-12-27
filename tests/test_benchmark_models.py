import unittest

import numpy as np
import pandas as pd

from scripts.benchmark_models import PERIODS, STATIC, measure, paired, planner_scores, segments
from src.features import HISTORY, STATION
from src.model import FEATURE_COLS


class BenchmarkTests(unittest.TestCase):
    def test_information_and_dates(self):
        self.assertEqual(set(FEATURE_COLS)-set(STATIC), set(HISTORY))
        for (_, end), (start, _) in zip(PERIODS.values(), list(PERIODS.values())[1:]):
            self.assertLessEqual(end, start)
        self.assertEqual(PERIODS["test"][0], "2026-02-01")

    def test_support_and_label_order(self):
        slots = [[0, 0]]*168
        planner = dict(year=2025, minimum=20, stations={
            "2": dict(slots=[[3, 19]] + slots[1:]),
            "1": dict(slots=[slots[0], [5, 20]] + slots[2:])})
        frame = pd.DataFrame({STATION: ["1", "2"], "slot": [1, 0]})
        np.testing.assert_allclose(planner_scores(frame, planner), [.25, np.nan])

    def test_calibration_boundaries(self):
        y = np.array([0, 1, 0, 1])
        self.assertEqual(measure(y, y)["ece"], 0)
        self.assertAlmostEqual(measure(y, [0, .9, .2, 1])["ece"], .075)
        with self.assertRaises(ValueError):
            measure(y, [0, .5, .5, np.nan])

    def test_paired_difference(self):
        df = pd.DataFrame({"target": pd.date_range("2026-02-01", periods=28),
                           "y": [0, 1]*14, "frequency": .5, "planner_2025": .5,
                           "static": .5, "full": [0, 1]*14})
        result = paired(df, ["frequency", "planner_2025", "static", "full"])
        row = result.query("model == 'full' and reference == 'static'").iloc[0]
        self.assertEqual((row.delta, row.lower, row.upper), (-.25, -.25, -.25))

    def test_target_time_slices(self):
        df = pd.DataFrame(dict(target=pd.to_datetime(["2026-02-01 08:00", "2026-02-02 08:00",
                                                      "2026-02-02 19:00"]),
                               holiday=0, station_tier=1))
        self.assertEqual(segments(df)["weekday_peak"].tolist(), [False, True, False])
