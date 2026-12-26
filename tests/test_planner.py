import json
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

from scripts.backtest_planner import recommend
from scripts.forecast import profile
from scripts.generate_forecast_tool import calendar, render


class PlannerTests(unittest.TestCase):
    def test_calendar(self):
        days = calendar(date(2027, 1, 1))
        self.assertEqual(len(days), 97)
        self.assertEqual(days["2027-03-14"]["skip"], [2])
        self.assertEqual(days["2027-03-15"]["weekday"], 0)
        self.assertEqual(calendar(date(2026, 11, 1))["2026-11-01"]["skip"], [1])

    def test_year_guard(self):
        with self.assertRaises(ValueError):
            render({"year": 2025}, date(2026, 1, 31))

    def test_profile_uses_reference_year_and_excludes_missing_hours(self):
        times = pd.date_range("2024-01-01", periods=366, freq="D")
        data = pd.DataFrame(dict(transit_timestamp=times, station_complex_id="1",
                                 high=times.month == 1, slot=times.weekday * 24))
        with patch("scripts.forecast.observations", return_value=data) as read:
            counts = profile(2024, {"1": 10})
        read.assert_called_once_with(date(2024, 1, 1), date(2025, 1, 1), {"1": 10})
        self.assertEqual(tuple(counts.loc[("1", 0)]), (5, 53))
        self.assertEqual(tuple(counts.loc[("1", 1)]), (0, 0))
        with patch("scripts.forecast.observations", return_value=data.iloc[:-1]):
            with self.assertRaises(ValueError):
                profile(2024, {"1": 10})

    def test_recommendation_boundaries_and_ties(self):
        rates = np.full((1, 24), .5)
        rates[0, [7, 9, 23]] = .1
        rates[0, 6] = np.nan
        chosen = recommend(rates)[0]
        self.assertEqual(chosen[0], 0)
        self.assertEqual(chosen[6], 6)
        self.assertEqual(chosen[8], 7)
        self.assertEqual(chosen[21], 23)

    def test_profile_integrity(self):
        path = Path(__file__).resolve().parents[1] / "visualizations/forecast_data.json"
        stations = json.loads(path.read_text())["stations"]
        self.assertEqual(len(stations), 428)
        self.assertEqual(len(set(s["name"] for s in stations.values())), len(stations))
        for station in stations.values():
            self.assertEqual(len(station["slots"]), 168)
            self.assertTrue(all(0 <= busy <= total <= 53 for busy, total in station["slots"]))
