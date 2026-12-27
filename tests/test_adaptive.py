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

    def test_weighted_scores_equal_expanded_rows(self):
        from scripts.adaptive_report import rank_metrics
        from scripts.benchmark_models import measure
        grouped = np.array([[0., .5, 1.], [3, 2, 3], [1, 1, 2]])
        y = np.array([0,0,1,0,1,0,1,1])
        p = np.repeat([0.,.5,1.], [3,2,3])
        expected = measure(y,p)
        for metric,value in rank_metrics([grouped]).items():
            self.assertAlmostEqual(value,expected[metric])

    def test_oracle_ignores_missing_and_midnight_wrap(self):
        from scripts.adaptive_report import oracle
        y = np.array([[[5., np.nan, 7., 2., 1.]]])
        np.testing.assert_allclose(oracle(y), [[[5,2,1,1,1]]])

    def test_smoothing_breaks_zero_ties(self):
        from scripts.backtest_planner import recommend
        n = np.full((1,24), 20)
        n[0,10] = 52
        stats = np.zeros_like(n), n, .2
        self.assertEqual(recommend(rates(stats,"none"))[0,8], 8)
        self.assertEqual(recommend(rates(stats,"jeffreys"))[0,8], 10)

    def test_saved_scorecards(self):
        from scripts.adaptive import OUT
        scores = pd.read_csv(OUT/"scores.csv")
        segments = pd.read_csv(OUT/"segments.csv")
        self.assertEqual(set(scores.delay),{7,14,21})
        for _, group in scores.groupby("delay"):
            self.assertEqual(group.model.nunique(),7)
            self.assertEqual(group.matched.nunique(),1)
            self.assertEqual(group.common_choices.nunique(),1)
        for _, group in segments.groupby("axis"):
            for row in scores.query("delay==14").itertuples():
                self.assertEqual(group.rows.sum(), row.matched)
                self.assertAlmostEqual(np.average(group[row.model],weights=group.rows),row.brier)
