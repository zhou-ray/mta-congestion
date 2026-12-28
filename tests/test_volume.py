from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb
import numpy as np
import pandas as pd

from scripts.evaluate_volume import interval, metrics, top
from scripts.fit_volume import BASE, ML, predict
from scripts.volume import START, batch, seasonal, select
from src.entries import grid, hourly


class VolumeTests(unittest.TestCase):
    def test_query_and_grid(self):
        with TemporaryDirectory() as root, duckdb.connect() as db:
            path = Path(root)/"hour.parquet"
            db.execute("""COPY (SELECT * FROM (VALUES
                ('01', timestamp '2024-03-10 01:00', 3),
                ('01', timestamp '2024-03-10 01:00', 4),
                ('01', timestamp '2024-03-10 02:00', 10),
                ('01', timestamp '2024-03-10 03:00', 0),
                ('01', timestamp '2024-03-11 00:00', 20))
                t(station_complex_id, transit_timestamp, ridership)) TO ?""", [str(path)])
            start, end = pd.Timestamp("2024-03-10"), pd.Timestamp("2024-03-11")
            frame = hourly(start, end, root)
            a = grid(frame, ["01"], start, end)
            np.testing.assert_allclose(a[0,0,:4], [np.nan,7,np.nan,0])
            with self.assertRaises(ValueError):
                grid(frame, ["1"], start, end)

    def test_week_alignment_and_missing(self):
        x = np.full((364,1,24), np.nan)
        x[-8,0,5], x[-99,0,5] = 30, 0
        end = pd.Timestamp("2024-05-01")
        result = seasonal(x, end)
        for key, expected in dict(R0=30, R1=15, R2=15, R3=20, age=7, support=2).items():
            self.assertAlmostEqual(result[key][end.weekday(),0,5], expected)

    def test_cutoff_support_and_clock(self):
        x = np.ones((500,2,24))
        days = pd.date_range("2024-03-08", periods=4)
        end = (days[0]-START).days-14
        x[end-7*19::-7,0,:] = np.nan
        x[end-7*20::-7,1,:] = np.nan
        first, _, mask, n = batch(x, days, 14)
        self.assertFalse(mask[0,0].any())
        self.assertTrue(mask[0,1].all())
        self.assertFalse(mask[2,:,2].any())
        self.assertEqual(n, 190)
        x[end+1:] = 9000
        pd.testing.assert_frame_equal(first, batch(x, days, 14)[0])
        with self.assertRaises(ValueError):
            batch(x, days, 0)

    def test_ties_and_residual(self):
        self.assertEqual(select(dict(R0=1,R1=1.004,R2=2,R3=3), BASE), "R1")
        self.assertEqual(select(dict(R5=1.006,R6=1), ML), "R6")
        np.testing.assert_array_equal(top(np.ones((1,11)))[0], np.arange(10))
        class Fake:
            def predict(self, x):
                return np.array([-8., -1.])
        x = pd.DataFrame(dict(R1=[4,4]))
        np.testing.assert_array_equal(predict("R6", x, {"R6":Fake()}), [0,3])

    def test_weighted_interval_and_metrics(self):
        np.testing.assert_allclose(interval([[10,-20],[100,-200]]), [-2,-2])
        self.assertIsNone(metrics([3,0,2,4,2])["wape"])
        self.assertAlmostEqual(metrics([2,10,3,5,-1])["volume_bias"], -.1)
