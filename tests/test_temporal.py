from unittest import TestCase
from unittest.mock import patch

import duckdb
import pandas as pd

from src.dataset import batches
from src.features import (HISTORY, STATION, TIME, add_congestion_label,
                          add_holiday_features, add_lag_features)
from src.station_features import fit_station_features


def series(start="2023-01-01", n=180):
    return pd.DataFrame({STATION: "a", TIME: pd.date_range(start, periods=n, freq="h"),
                         "ridership": range(n)})


def label(df):
    return add_congestion_label(df, precomputed_thresholds={"a": 2})


class TemporalTest(TestCase):
    def test_gap_and_tail(self):
        df = series(n=6).drop(2)
        result = label(df)
        self.assertEqual(result.ridership.tolist(), [1, 3])
        self.assertEqual(result.target_timestamp.tolist(), df.loc[[3, 5], TIME].tolist())
        self.assertTrue(result.is_congested.all())

    def test_stations_gaps_and_past_only(self):
        a = series().drop(1)
        b = series().assign(station_complex_id="b", ridership=999)
        df = add_lag_features(pd.concat([b, a]).sample(frac=1))
        rows = df[df[STATION] == "a"].set_index("ridership")
        self.assertTrue(pd.isna(rows.loc[2, "lag_1"]))
        self.assertTrue(pd.isna(rows.loc[25, "lag_24"]))
        self.assertTrue(pd.isna(rows.loc[169, "lag_168"]))
        self.assertEqual(rows.loc[168, "lag_168"], 0)
        self.assertEqual(rows.loc[168, "roll_mean_24"], 155.5)
        self.assertEqual(rows.loc[168, "roll_mean_168"], (sum(range(168))-1)/167)
        changed = a.copy()
        changed.loc[168:, "ridership"] = 10000
        self.assertEqual(add_lag_features(changed).iloc[-12][HISTORY].tolist(),
                         rows.loc[168, HISTORY].tolist())

    def test_dst(self):
        spring = label(series("2024-03-10", 6))
        self.assertEqual(spring.target_timestamp.dt.hour.tolist(), [3, 4, 5])
        fall = label(series("2024-11-03", 6))
        self.assertEqual(fall[TIME].dt.hour.tolist(), [2, 3])
        self.assertEqual(fall.target_timestamp.dt.hour.tolist(), [4, 5])

    def test_duplicate_timestamp(self):
        with self.assertRaises(ValueError):
            add_lag_features(pd.concat([series(), series()]))

    def test_month_and_split_boundaries(self):
        raw = series("2023-12-20", 24*47)
        def read(start, end, station_id=None):
            return raw[raw[TIME].between(start, end, inclusive="left")]
        with patch("src.dataset.get_hourly_ridership", side_effect=read), \
             patch("src.dataset.merge_station_features", side_effect=lambda df, _: df):
            frames = list(batches(("2024-01-01", "2024-02-03"), None, {"a": 10}))
        jan, feb = frames
        self.assertEqual(len(jan), 744)
        self.assertEqual(len(feb), 46)
        self.assertEqual(jan.iloc[0].lag_168, 120)
        self.assertEqual(feb.iloc[0].lag_1, jan.iloc[-1].ridership)
        self.assertEqual(jan.iloc[-1].target_timestamp, pd.Timestamp("2024-02-01 01:00"))
        self.assertEqual(feb.iloc[-1].target_timestamp, pd.Timestamp("2024-02-02 23:00"))

    def test_training_only(self):
        with duckdb.connect() as db, patch("src.station_features.get_connection", return_value=db):
            db.execute("""
                CREATE TABLE ridership AS
                SELECT i::varchar station_complex_id, 'Stop (A)' station_complex,
                       'Queens' borough, TIMESTAMP '2023-01-01' + j * INTERVAL 1 HOUR transit_timestamp,
                       i+j ridership FROM range(1,5) a(i), range(2) b(j)
            """)
            before, thresholds = fit_station_features()
            db.execute("INSERT INTO ridership VALUES ('1','Leak (A,B)','Bronx','2024-01-01',100000)")
            after, updated = fit_station_features()
        pd.testing.assert_frame_equal(before.sort_values(STATION).reset_index(drop=True),
                                      after.sort_values(STATION).reset_index(drop=True))
        self.assertEqual(thresholds, updated)
        self.assertAlmostEqual(updated["1"], 1.8)

    def test_calendar(self):
        df = add_holiday_features(series("2027-11-20", 24*7))
        self.assertEqual(df.is_pre_thanksgiving_saturday.sum(), 24)
        self.assertEqual(df.is_thanksgiving_eve.sum(), 24)
        self.assertTrue(df.loc[df[TIME].dt.day == 25, "is_holiday"].all())

    def test_save_fitted_state(self):
        from tempfile import TemporaryDirectory
        from src import model

        with TemporaryDirectory() as folder, patch.object(model, "MODELS_PATH", folder):
            with self.assertRaises(FileNotFoundError):
                model.load_bundle()
            stations = pd.DataFrame({STATION: ["a"], "avg_ridership": [10.]})
            model.save_model({"stations": stations, "thresholds": {"a": 9}, "model": None},
                             model.BUNDLE)
            saved = model.load_bundle()
            pd.testing.assert_frame_equal(saved["stations"], stations)
            self.assertEqual(saved["thresholds"], {"a": 9})
