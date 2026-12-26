import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
from scripts.evaluate_2025 import metrics, report


class MetricsTest(unittest.TestCase):
    def setUp(self):
        self.frame = pd.DataFrame({
            "station": ["1", "1", "2", "2"], "borough": ["a", "a", "b", "b"],
            "origin": pd.date_range("2025-01-31 20:00", periods=4, freq="h"),
            "target": pd.date_range("2025-01-31 22:00", periods=4, freq="h"),
            "actual": [0, 0, 1, 1], "probability": [0., .5, .25, 1.]})

    def test_threshold_and_ranking(self):
        m = metrics(self.frame, curve=True)
        self.assertEqual([m[k] for k in ("tn", "fp", "fn", "tp")], [2, 0, 1, 1])
        self.assertEqual(m["roc_auc"], .75)
        self.assertAlmostEqual(m["average_precision"], 5/6)
        self.assertAlmostEqual(m["brier"], (.25 + .75**2)/4)

    def test_single_class(self):
        m = metrics(self.frame.iloc[:2])
        for metric in ["roc_auc", "average_precision", "precision", "recall", "f1"]:
            self.assertIsNone(m[metric])

    def test_group_coverage_and_target_dates(self):
        with TemporaryDirectory() as folder:
            output = Path(folder)
            report(self.frame, output)
            overall = json.loads((output / "metrics.json").read_text())
            self.assertEqual(overall["rows"], 4)
            for path in output.glob("*.csv"):
                self.assertEqual(pd.read_csv(path).rows.sum(), 4)
            months = pd.read_csv(output / "target_month.csv")
            self.assertEqual(months.rows.tolist(), [2, 2])
            self.assertEqual(overall["ece_10"], .3125)
