import unittest

import numpy as np
import pandas as pd

from scripts.audit_demand import clock, gaps


class DemandAuditTests(unittest.TestCase):
    def test_exclude_both_clock_changes(self):
        for start, skipped in [("2025-03-09", 2), ("2025-11-02", 1)]:
            hours = clock(start, pd.Timestamp(start)+pd.Timedelta(days=1))
            self.assertEqual(len(hours), 23)
            self.assertNotIn(skipped, hours.hour)

    def test_gaps_do_not_swallow_recorded_zeros(self):
        self.assertEqual(list(gaps([np.nan, 0, np.nan, np.nan, 1, np.nan])),
                         [(0, 0), (2, 3), (5, 5)])
        self.assertEqual(list(gaps([0, 1])), [])
        self.assertEqual(list(gaps([np.nan]*24)), [(0, 23)])
