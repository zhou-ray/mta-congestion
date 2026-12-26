import json
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd
import polars as pl

from src import fetcher, writer
from src.features import add_congestion_label
from src.model import load_thresholds
from src.station_features import build_station_features, merge_station_features


class IngestionTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.multiple(writer, RAW_DATA_PATH=root, CACHE_PATH=root))
        self.enterContext(patch.object(fetcher, "PAGE_SIZE", 1))
        self.start, self.end = date(2025, 1, 1), date(2025, 2, 1)
        self.path = writer.partition_path(self.start)
        self.rows = [dict(transit_timestamp="2025-01-01T00:00:00.000", transit_mode="subway",
                          station_complex_id="1", station_complex="Station", borough="Queens",
                          payment_method="card", fare_class_category=fare, ridership="2",
                          transfers="0", latitude="40", longitude="-73") for fare in ("a", "b")]
        self.enterContext(patch.object(fetcher, "query", side_effect=self.api))

    def api(self, url, **params):
        if "$select" in params:
            return [{"n": str(len(self.rows)), "latest": self.rows[-1]["transit_timestamp"]}]
        self.assertEqual(params["$order"], "transit_timestamp,:id")
        i = params["$offset"]
        return self.rows[i:i+1]

    def run_sync(self):
        fetcher.sync("mock", self.start, self.end, incremental=True)

    def test_bad_transfers_do_not_remove_entries(self):
        self.rows[0]["transfers"] = "-1"
        self.rows[1]["transfers"] = "3"
        self.run_sync()
        data = pl.read_parquet(self.path)
        self.assertEqual(data["transfers"].null_count(), 2)
        self.assertEqual(data["ridership"].sum(), 4)

    def test_negative_entries_stop_ingestion(self):
        self.rows[0]["ridership"] = "-1"
        with self.assertRaisesRegex(ValueError, "Invalid ridership"):
            self.run_sync()
        self.assertFalse(self.path.exists())
        self.assertIsNone(writer.get_watermark())

    def test_unchanged_month_needs_only_summary(self):
        self.run_sync()
        with patch.object(fetcher, "download", side_effect=AssertionError("Unneeded download")):
            fetcher.sync("mock", self.start, self.end)

    def test_incremental_overlap_only(self):
        from datetime import datetime
        writer.set_watermark(datetime(2025, 11, 30, 23))
        with patch.object(fetcher, "refresh_month", return_value=datetime(2025, 12, 31, 23)) as run:
            fetcher.sync("mock", self.start, date(2026, 1, 1), incremental=True)
        self.assertEqual([call.args[1].month for call in run.call_args_list if call.args[3]],
                         [10, 11, 12])

    def test_unreadable_month_is_replaced(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_bytes(b"truncated")
        fetcher.sync("mock", self.start, self.end)
        self.assertEqual(pl.read_parquet(self.path).height, 2)

    def test_replay_and_correction(self):
        self.run_sync()
        self.run_sync()
        self.assertEqual(pl.read_parquet(self.path).height, 2)
        self.rows[0]["ridership"] = "7"
        self.run_sync()
        self.assertEqual(pl.read_parquet(self.path)["ridership"].sum(), 9)
        self.assertEqual(writer.get_watermark(), "2025-01-01T00:00:00")

    def test_backfill_repairs_short_partition(self):
        self.run_sync()
        pl.read_parquet(self.path).head(1).write_parquet(self.path)
        fetcher.sync("mock", self.start, self.end)
        self.assertEqual(pl.read_parquet(self.path).height, 2)
        fetcher.sync("mock", self.start, self.end)

    def test_bad_batch_preserves_checkpoint(self):
        self.run_sync()
        old = self.path.read_bytes()
        self.rows[1] = self.rows[0]
        with self.assertRaises(ValueError):
            self.run_sync()
        self.assertEqual(self.path.read_bytes(), old)
        self.assertEqual(writer.get_watermark(), "2025-01-01T00:00:00")

    def test_interrupted_download(self):
        with patch.object(fetcher, "query", side_effect=[
                [{"n": "2", "latest": self.rows[1]["transit_timestamp"]}], self.rows[:1], []]):
            with self.assertRaises(ValueError):
                self.run_sync()
        self.assertFalse(self.path.exists())
        self.assertIsNone(writer.get_watermark())

    def test_checkpoint_survives_failure_in_next_month(self):
        with self.assertRaises(ValueError):
            fetcher.sync("mock", self.start, date(2025, 3, 1), incremental=True)
        self.assertTrue(self.path.exists())
        self.assertFalse(writer.partition_path(self.end).exists())
        self.assertEqual(writer.get_watermark(), "2025-01-01T00:00:00")

    def test_changed_source_during_fetch(self):
        with patch.object(fetcher, "summary", side_effect=[
                (2, fetcher.datetime(2025, 1, 1)), (3, fetcher.datetime(2025, 1, 1))]):
            with self.assertRaisesRegex(ValueError, "Source changed"):
                self.run_sync()
        self.assertFalse(self.path.exists())
        self.assertIsNone(writer.get_watermark())

    def test_failed_replace(self):
        self.run_sync()
        old = self.path.read_bytes()
        with self.assertRaises(OSError), writer.atomic_file(self.path) as temp:
            temp.write_bytes(b"partial")
            raise OSError
        self.assertEqual(self.path.read_bytes(), old)


class StationTest(unittest.TestCase):
    def test_artifacts(self):
        stations = build_station_features()
        ids = set(stations.station_complex_id)
        lookup = Path(__file__).resolve().parents[1] / "data/lag_lookup.json"
        self.assertEqual(ids, set(json.loads(lookup.read_text())))
        self.assertEqual(ids, set(load_thresholds()))
        self.assertEqual(len(ids), len(stations))

    def test_rename_and_missing_threshold(self):
        stations = build_station_features()
        sid = stations.iloc[0].station_complex_id
        df = pd.DataFrame({"station_complex_id": [sid]*3, "ridership": [1, 2, 9],
                           "transit_timestamp": pd.date_range("2024-01-01", periods=3, freq="h"),
                           "station_complex": ["old", "old", "new"]})
        merged = merge_station_features(df, stations)
        self.assertFalse(merged.station_tier.isna().any())
        labeled = add_congestion_label(merged, precomputed_thresholds={sid: 8})
        self.assertEqual(labeled.is_congested.iloc[0], 1)
        with self.assertRaises(ValueError):
            add_congestion_label(merged, precomputed_thresholds={})
