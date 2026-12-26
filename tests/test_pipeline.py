"""Offline integration test using two small synthetic monthly partitions."""
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np

from src import fetcher, model, query, writer
from src.dataset import dataset
from src.station_features import fit_station_features


class PipelineTest(unittest.TestCase):
    def test_ingest_to_prediction(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.multiple(writer, RAW_DATA_PATH=root, CACHE_PATH=root))
        self.enterContext(patch.object(query, "PARQUET_PATH", root))
        self.enterContext(patch.object(model, "MODELS_PATH", root))
        self.enterContext(patch.object(fetcher, "PAGE_SIZE", 137))
        for month in (12, 1):
            start = date(2023, 12, 1) if month == 12 else date(2024, 1, 1)
            stop = date(2024, 1, 1) if month == 12 else date(2024, 2, 1)
            first = datetime(2023, 12, 20) if month == 12 else datetime(2024, 1, 1)
            rows = [dict(transit_timestamp=(first + timedelta(hours=h)).isoformat(),
                         station_complex_id=str(i), station_complex=f"Station {i} (A)",
                         transit_mode="subway", borough="Queens", fare_class_category="regular",
                         payment_method="card", ridership=str(i * (1 + h % 24)),
                         transfers="0", latitude="40", longitude="-73")
                    for h in range(12 * 24) for i in range(1, 5)]

            def page(url, **params):
                if "$select" in params:
                    return [{"latest": rows[-1]["transit_timestamp"], "n": str(len(rows))}]
                offset = params["$offset"]
                return rows[offset:offset + params["$limit"]]

            with patch.object(fetcher, "query", side_effect=page):
                fetcher.sync("mock", start, stop)

        self.assertEqual(len(query.get_busiest_stations(limit=2)), 2)
        self.assertEqual(len(query.get_ridership_by_hour()), 24)
        self.assertEqual(len(query.get_ridership_by_day_of_week()), 168)
        self.assertEqual(query.get_ridership_by_borough().records.sum(), 2304)
        stations, cutoffs = fit_station_features()
        train = dataset(("2023-12-20", "2024-01-01"), stations, cutoffs)
        val = dataset(("2024-01-01", "2024-01-13"), stations, cutoffs)
        self.assertEqual(len(train), 4 * (288 - 168 - 2))
        self.assertEqual(len(val), 4 * (288 - 2))
        x, y = model.prepare_features(train)
        vx, vy = model.prepare_features(val)
        clf = model.train(x, y).set_params(n_estimators=3, n_jobs=1)
        clf.fit(x, y, eval_set=[(vx, vy)], verbose=False)
        model.save_model(dict(model=clf, stations=stations, thresholds=cutoffs), model.BUNDLE)
        scores = model.load_bundle()["model"].predict_proba(vx)
        np.testing.assert_array_equal(scores, clf.predict_proba(vx))
        self.assertTrue(np.isfinite(scores).all())
