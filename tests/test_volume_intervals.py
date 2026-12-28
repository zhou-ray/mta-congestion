import unittest

import numpy as np

from scripts.volume_intervals import bounds, bootstrap, calibrate, groups, measures, radius


class VolumeIntervalTests(unittest.TestCase):
    def test_rank_and_invalid_calibration(self):
        self.assertEqual(radius(np.arange(1, 101)), 91)
        self.assertEqual(radius(np.arange(9)), 8)
        for x in (np.ones(8), np.full(10,np.nan), -np.ones(10)):
            with self.assertRaises(ValueError):
                radius(x)

    def test_edges_and_holiday_precedence(self):
        band, day = groups(np.array([0,9.9,10,6400]), [0,1,1,0], [0,0,1,1])
        np.testing.assert_array_equal(band, [0,0,1,10])
        np.testing.assert_array_equal(day, [0,1,2,2])
        with self.assertRaises(ValueError):
            groups(np.array([-1]), [0], [0])

    def test_fallback_integer_limits(self):
        table = calibrate(np.r_[np.ones(1000)*1.2, np.ones(500)*6],
                          np.zeros(1500), np.r_[np.zeros(1000),np.ones(500)])
        self.assertEqual([r["source"] for r in table["cells"][:4]], ["cell","band","band","pool"])
        lo, hi = bounds(np.array([.3,3.,12.]), [0,1,0], [0,0,1], table)
        np.testing.assert_array_equal(lo,[0,0,6])
        np.testing.assert_array_equal(hi,[2,9,18])

    def test_inclusive_score(self):
        hit, below, above, width, score = measures(np.arange(5), np.ones(5), np.full(5,3))
        np.testing.assert_array_equal(hit,[False,True,True,True,False])
        self.assertEqual(below.sum(), 1)
        self.assertEqual(above.sum(), 1)
        np.testing.assert_array_equal(score,[22,2,2,2,22])

    def test_paired_resampling(self):
        ci = bootstrap({0:[10,9,-20], 1:[100,90,-200]})
        np.testing.assert_allclose(ci["coverage"], [.9,.9])
        np.testing.assert_allclose(ci["score_delta"], [-2,-2])
