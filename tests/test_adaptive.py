import unittest

import numpy as np
import pandas as pd

from scripts.adaptive import counts, rates, window, grid


class AdaptiveTests(unittest.TestCase):
    def test_cutoff(self):
        issue = pd.Timestamp("2026-06-01")
        start, end = window(issue, 14, 52)
        self.assertEqual(end, pd.Timestamp("2026-05-18"))
        self.assertEqual((end-start).days, 363)
        self.assertEqual(window(issue, 7, 0)[1], pd.Timestamp("2025-12-31"))

    def test_alignment_missing_and_support(self):
        x = np.zeros((7*20, 1, 2))
        x[-1, 0, :] = 1
        x[0, 0, 0] = np.nan
        p = rates(counts(x, 3, 0), "none")
        self.assertEqual(p[3, 0, 0], .05)
        self.assertTrue(np.isnan(p[4, 0, 0]))
        self.assertEqual(p[4, 0, 1], 0)

    def test_decay_and_normalization(self):
        x = np.zeros((7*26, 1, 1))
        x[-1, 0, 0] = 1
        recent = counts(x, 0, 13)
        x[-1, 0, 0] = 0
        x[-1-13*7, 0, 0] = 1
        older = counts(x, 0, 13)
        self.assertAlmostEqual(recent[0][0,0,0], 2*older[0][0,0,0])
        self.assertAlmostEqual(rates(recent, "laplace")[0,0,0], (recent[0][0,0,0]+1)/28)

    def test_priors(self):
        stats = np.array([0.]), np.array([52]), np.array([.2])
        self.assertAlmostEqual(rates(stats,"laplace")[0], 1/54)
        self.assertAlmostEqual(rates(stats,"jeffreys")[0], .5/53)
        self.assertAlmostEqual(rates(stats,"station")[0], .4/54)
        self.assertEqual(len(set(grid())), 25)
