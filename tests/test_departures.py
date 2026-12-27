import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

from scripts.departures import choose, compare
from scripts.shadow_refresh import IDS, score


class DepartureTests(unittest.TestCase):
    def test_cost_and_boundaries(self):
        p = np.full((1, 1, 24), np.nan)
        p[0, 0, [0, 1, 2, 23]] = [.5, .4, .35, 0]
        self.assertEqual(choose(p)[0, 0, 0], 0)
        p[0, 0, 1:3] = [.3, .26]
        self.assertEqual(choose(p)[0, 0, 0], 1)
        self.assertEqual(choose(p, .01)[0, 0, 0], 2)
        self.assertEqual(choose(p)[0, 0, 3], 3)

    def test_support(self):
        x = np.zeros((1, 1, 24))
        with self.assertRaises(ValueError):
            list(compare(x, 1, x, x+np.nan))

    def test_partial_and_repeated_scoring(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"shadow.npz"
            p = np.zeros((2, len(IDS), 24))
            p[0, :, 8] = .9
            np.savez(path, ids=IDS, dates=pd.date_range("2027-01-01", periods=2).values,
                     captured="2026-12-31T12:00:00+00:00", control=p, candidate=p,
                     model_sha256="fixture")
            original = path.read_bytes()
            data = SimpleNamespace(start=pd.Timestamp("2027-01-01"), cuts=1, entries=p[:0])
            output = path.with_name("scores.csv")
            score(data, path)
            self.assertFalse(output.exists())
            data.entries = 10*p[:1]
            score(data, path)
            self.assertTrue((pd.read_csv(output).wins == len(IDS)).all())
            data.entries = 10*p
            score(data, path)
            score(data, path)
            self.assertTrue((pd.read_csv(output).rows == p.size).all())
            self.assertEqual(path.read_bytes(), original)
