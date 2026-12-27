import unittest

import numpy as np
import pandas as pd

from scripts.operational import (Data, START, issues, weekly, weekend_rule,
                                 logit, holiday_flags)


class OperationalTests(unittest.TestCase):
    def test_separation(self):
        for earlier, later in zip(["fit","select","calibrate"],["select","calibrate","test"]):
            last = max(d[-1] for d in issues(earlier))
            self.assertLess(last, next(issues(later))[0]-pd.Timedelta(days=21))

    def test_no_post_cutoff_information(self):
        days = pd.date_range("2024-03-08",periods=4)
        data = Data.__new__(Data)
        data.cuts = np.array([[5]])
        data.entries = np.ones((500,1,24))
        data.stations = pd.DataFrame(dict(station_tier=[1],num_lines=[2],
                                          is_terminal=[0],avg_ridership=[10]))
        cutoff = (days[0]-START).days-14
        a = data.batch(days,14)
        data.entries[cutoff+1:] = 20
        b = data.batch(days,14)
        pd.testing.assert_frame_equal(a[0],b[0])
        self.assertFalse(b[3][2,0,2])
        self.assertFalse(a[-1].any())
        self.assertTrue(b[-1].all())
        # A real issue has no target rows in storage yet.
        data.entries = data.entries[:cutoff+1]
        future = data.features(days,14)
        pd.testing.assert_frame_equal(a[0],future[0])
        np.testing.assert_array_equal(a[3],future[3])
        with self.assertRaises(ValueError):
            data.features(days,13)
        data.entries[cutoff] = 20
        self.assertGreater(data.features(days,14)[1].sum(),0)

    def test_yearly_change_and_recent_frequency(self):
        history = np.ones((728,1,24))
        history[-28:] = 3
        x, _, _ = weekly(history,np.array([[2]]),pd.Timestamp("2025-01-01"))
        np.testing.assert_allclose(x["p4"],1)
        np.testing.assert_allclose(x["p52"],4/52)
        np.testing.assert_allclose(x["yoy"],1)
        self.assertTrue(np.isfinite(logit(np.array([0,1]))).all())

    def test_holiday_rule(self):
        days = pd.to_datetime(["2026-11-26","2026-11-27","2026-07-04","2026-09-07"])
        result = weekend_rule(np.full(4,.7),np.array([.1,.1,.1,np.nan]),
                              days.weekday.to_numpy(),holiday_flags(days))
        np.testing.assert_allclose(result,[.1,.7,.7,.7])
