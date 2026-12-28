from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import stage_dashboard as job


class StageTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        issue = Path(tmp.name)
        self.root = issue/"releases"
        self.day = issue/"2026-12-28.json"
        self.day.write_bytes(b"[[1,2,0,3,32,1]]")
        (issue/"forecast.npz").write_bytes(b"private archive")
        meta = dict(issued="2026-12-27", cutoff="2026-12-16", timezone="America/New_York",
                    stations=[dict(id="610", private="hidden")], model_sha256="hidden",
                    days={self.day.stem: dict(sha256=job.digest(self.day), private="hidden")})
        fake = patch.object(job, "verified_issue", return_value=(issue, meta, "days-123"))
        fake.start()
        self.addCleanup(fake.stop)
        assets = patch.object(job, "assets", return_value={"network.js": b"sample"})
        assets.start()
        self.addCleanup(assets.stop)

    def test_repeatable_allowlist(self):
        site = job.stage(self.root)
        self.assertEqual(site, job.stage(self.root))
        name = sha256(b"sample").hexdigest()[:16]+"-network.js"
        self.assertEqual(set(job.inventory(site)), {
            Path("index.html"), Path(name), Path("days-123")/self.day.name})
        page = (site/"index.html").read_text()
        self.assertIn(name, page)
        self.assertNotIn('"private":', page)
        self.assertNotIn("model_sha256", page)
        self.assertIn('"transport":"json"', page)
        self.assertEqual((site/"days-123"/self.day.name).read_bytes(), self.day.read_bytes())

    def test_corruption_preserves_previous_release(self):
        site = job.stage(self.root)
        before = job.inventory(site)
        self.day.write_bytes(b"[]")
        with self.assertRaisesRegex(ValueError, "Day changed"):
            job.stage(self.root)
        self.assertEqual(job.inventory(site), before)
        self.assertEqual(list(self.root.iterdir()), [site])

    def test_existing_release_is_never_overwritten(self):
        site = job.stage(self.root)
        (site/"index.html").write_text("changed")
        with self.assertRaisesRegex(ValueError, "Stored release"):
            job.stage(self.root)
        self.assertEqual((site/"index.html").read_text(), "changed")
