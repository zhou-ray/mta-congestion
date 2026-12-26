"""Offline checks against the published historical data."""
import csv
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


def asset(name):
    return json.loads((ROOT / "visualizations" / name).read_text())


class Visualizations(unittest.TestCase):
    def test_map_matches_evaluation(self):
        with (ROOT / "results/retrospective/station.csv").open() as f:
            scores = {r["station"]: float(r["roc_auc"]) for r in csv.DictReader(f)}
        markers = asset("station_data.json")
        self.assertEqual(len(markers), 428)
        self.assertEqual({m["id"]: m["auc"] for m in markers}, scores)
        for m in markers:
            self.assertTrue(0 <= m["congestion_rate"] - m["drift"] <= 1)

    def test_playback(self):
        data = asset("animation_data.json")
        self.assertEqual(len(data["daily"]), 428)
        self.assertEqual(set(data["daily"]), set(data["meta"]))
        self.assertEqual(set(data["week"]), {
            f"2025-10-{day:02} {hour:02}:00:00" for day in range(6, 13) for hour in range(24)})
        for frame in data["week"].values():
            self.assertTrue(frame.keys() <= data["daily"].keys())
            for point in frame.values():
                self.assertAlmostEqual(point["n"], min(point["r"]/data["scale"], 1), delta=.00006)
