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

    def test_rolling_state_matches_page_and_control_thresholds(self):
        root = Path(__file__).resolve().parents[1] / "visualizations"
        control = json.loads((root / "forecast_data.json").read_text())
        state = json.loads((root / "planner_state.json").read_text())
        profile = state["profile"]
        start = date.fromisoformat(profile["start"])
        end = date.fromisoformat(profile["end"])
        self.assertEqual((end-start).days, 363)
        self.assertEqual(profile["minimum"], 20)
        self.assertEqual(profile["stations"].keys(), control["stations"].keys())
        for sid, row in profile["stations"].items():
            self.assertEqual(row["threshold"], control["stations"][sid]["threshold"])
            self.assertEqual(len(row["slots"]), 168)
            self.assertTrue(all(0 <= hits <= n <= 52 for hits, n in row["slots"]))
        page = (root / "forecast.html").read_text()
        embedded, _ = json.JSONDecoder().raw_decode(page.split("const data = ", 1)[1])
        self.assertEqual(embedded["through"], state["through"])
        for key, value in profile.items():
            self.assertEqual(value, embedded[key])

    def test_new_year_window_omits_outside_rows_and_dst(self):
        import tempfile
        import duckdb
        from scripts.forecast import build_period
        with tempfile.TemporaryDirectory() as folder, duckdb.connect() as db:
            db.sql("""
                SELECT CAST(t AS timestamp) AS transit_timestamp, '1' AS station_complex_id,
                       'Example' AS station_complex, 'Queens' AS borough,
                       CASE WHEN t::date IN ('2025-12-17','2026-12-17') THEN 100 ELSE 1 END AS ridership
                FROM generate_series(timestamp '2025-12-17',timestamp '2026-12-17 23:00:00',
                                     interval 1 hour) AS hours(t)
            """).write_parquet(str(Path(folder) / "sample.parquet"))
            result = build_period(date(2025,12,18),date(2026,12,17),{"1":2},folder)
            slots = result["stations"]["1"]["slots"]
            self.assertEqual(sum(h for h,n in slots), 0)
            self.assertEqual(sum(n for h,n in slots), 364*24-2)
            self.assertEqual(slots[6*24+1], [0,51])
            self.assertEqual(slots[6*24+2], [0,51])
