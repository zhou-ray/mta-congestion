import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from scripts import network_forecast as job
from scripts.volume import START, batch, features


class NetworkTests(unittest.TestCase):
    def test_no_labels_and_clock(self):
        days = pd.date_range("2024-03-09", periods=3)
        history = np.ones((364,2,24),dtype="float32")
        end = days[0]-pd.Timedelta(days=14)
        x, mask, count = features(history,end,days)
        self.assertEqual(count,142)
        self.assertFalse(mask[1,:,2].any())
        entries = np.ones(((days[-1]-START).days+1,2,24))
        ref, _, ok, n = batch(entries,days,14)
        pd.testing.assert_frame_equal(x,ref)
        np.testing.assert_array_equal(mask,ok)
        self.assertEqual(count,n)
        with self.assertRaises(ValueError):
            features(history,days[0],days)

    def test_payload(self):
        a = np.full((1,2,6),np.nan)
        a[0,0] = [0, 2.31, 0, 5, 21, 4]
        valid = np.array([[True,False]])
        job.validate(a,valid)
        self.assertEqual(json.loads(job.day_bytes(a)),[[0,2.3,0,5,21,4],None])
        for i, bad in [(0,-1),(0,6),(1,np.inf),(4,19),(5,364)]:
            broken = a.copy()
            broken[0,0,i] = bad
            with self.assertRaises(ValueError):
                job.validate(broken,valid)

    def test_scores_only_matured_observations(self):
        with TemporaryDirectory() as tmp, patch.object(job,"IDS",pd.Index(["01"])):
            root = Path(tmp)
            first = pd.Timestamp("2027-01-01")
            dates = pd.date_range(first, periods=90)
            values = np.full((90,1,24,6),np.nan)
            values[:,0,0] = [10,8,7,13,52,2]
            path = root/"forecast.npz"
            np.savez(path,dates=dates.to_numpy(),ids=["01"],values=values)
            info = dict(first="2027-01-01",issued="2026-12-31T20:00:00-05:00",
                        archive_sha256=job.digest(path))
            (root/"manifest.json").write_bytes(job.encode(info))
            actual = np.full((2,1,24),12.)
            self.assertIsNone(job.score_issue(root,actual,first-pd.Timedelta(days=1)))
            result = job.score_issue(root,actual,first)
            self.assertEqual(result["rows"],1)
            self.assertEqual(result["mae"],2)
            self.assertEqual(result["coverage"],1)
            self.assertEqual(job.score_issue(root,actual,dates[1])["rows"],2)
            path.write_bytes(b"invalid")
            with self.assertRaises(ValueError):
                job.score_issue(root,actual,first)
