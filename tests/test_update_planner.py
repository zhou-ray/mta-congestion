import json
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import update_planner as job


class UpdateTests(unittest.TestCase):
    def test_reference_rollover(self):
        self.assertEqual(job.reference_year(date(2027, 1, 31)), 2025)
        self.assertEqual(job.reference_year(date(2027, 2, 1)), 2026)

    def test_feed_guards(self):
        now = datetime(2026, 12, 27, tzinfo=job.NY)
        job.check_feed(now, now-timedelta(days=10), {})
        for age in (-1, 22):
            with self.assertRaises(ValueError):
                job.check_feed(now, now-timedelta(days=age), {})
        with self.assertRaises(ValueError):
            job.check_feed(now, now-timedelta(days=2), {"through": now.isoformat()})

    def test_skip_unchanged_and_recheck_overlap(self):
        with TemporaryDirectory() as folder, patch.object(job, "CACHE", Path(folder)), \
                patch.object(job, "refresh_month") as load, patch.object(job, "get_connection") as connect:
            latest = datetime(2026, 3, 1, 23, tzinfo=job.NY)
            db = connect.return_value.__enter__.return_value
            db.sql.return_value.fetchone.return_value = (
                datetime(2026, 1, 1), latest.replace(tzinfo=None), 60)
            for month in range(1, 4):
                path = job.CACHE / f"year=2026/month={month}/data.parquet"
                path.parent.mkdir(parents=True)
                path.touch()
            job.ingest(latest, 2025, False)
            load.assert_not_called()
            job.ingest(latest, 2025, True)
            self.assertEqual([call.args[1].month for call in load.call_args_list], [2, 3])
            db.sql.return_value.fetchone.return_value = (
                datetime(2026, 1, 1), latest.replace(tzinfo=None), 59)
            with self.assertRaises(ValueError):
                job.ingest(latest, 2025, False)

    def test_changed_source_preserves_published_files(self):
        with TemporaryDirectory() as folder, patch.object(job, "PUBLIC", Path(folder)), \
                patch.object(job, "ingest"), patch.object(job, "source_status") as status, \
                patch.object(job, "reference_year", return_value=2025):
            now = datetime.now(job.NY)
            status.side_effect = [(now, now, now), (now, now, now+timedelta(hours=1))]
            (job.PUBLIC / "forecast_data.json").write_text(json.dumps(
                {"year": 2025, "stations": {str(i): {"name": str(i), "slots": [[0, 1]]*168}
                                            for i in range(428)}}))
            page = job.PUBLIC / "forecast.html"
            page.write_text("prior build")
            with self.assertRaisesRegex(ValueError, "Source changed"):
                job.refresh()
            self.assertEqual(page.read_text(), "prior build")
            self.assertFalse((job.PUBLIC / "planner_state.json").exists())

    def test_rollover_reuses_only_verified_cache(self):
        with TemporaryDirectory() as folder, patch.object(job, "PUBLIC", Path(folder)), \
                patch.object(job, "CACHE", Path(folder)/"cache"), \
                patch.object(job, "ingest") as ingest, patch.object(job, "build") as build, \
                patch.object(job, "source_status") as status, \
                patch.object(job, "reference_year", return_value=2026), \
                patch.object(job, "render", return_value="refreshed"), \
                patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": ""}):
            station = {"name": "example", "threshold": 25, "slots": [[0, 20]]*168}
            stations = {str(i): dict(station, name=str(i)) for i in range(428)}
            baseline = job.PUBLIC / "forecast_data.json"
            baseline.write_text(json.dumps(dict(year=2025, stations=stations)))
            build.return_value = dict(year=2026, stations=stations)
            now = datetime.now(job.NY)
            status.return_value = now, now, now
            job.refresh()
            job.refresh()
            (job.CACHE / "version.json").write_text("old version")
            job.refresh()
            self.assertEqual([call.args[-1] for call in ingest.call_args_list], [True, False, True])
            self.assertEqual(json.loads(baseline.read_text())["year"], 2025)
            state = json.loads((job.PUBLIC / "planner_state.json").read_text())
            self.assertEqual(state["profile"]["year"], 2026)
            self.assertEqual(build.call_args.kwargs["cutoffs"]["1"], 25)
