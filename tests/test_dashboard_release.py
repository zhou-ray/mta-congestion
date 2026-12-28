from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from datetime import date, timedelta

from scripts import dashboard_release as release


class DashboardReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.site = Path(temp.name)/"source"
        self.dest = Path(temp.name)/"dest"
        folder = "days-"+"0"*16
        (self.site/folder).mkdir(parents=True)
        checksum = sha256(b"[]").hexdigest()
        names = [checksum[:16]+"-"+name for name in (*release.APP,*release.LIBS,"network.js")]
        for name in names:
            (self.site/name).write_bytes(b"[]")
        days = {}
        for i in range(90):
            day = (date(2026,12,28)+timedelta(days=i)).isoformat()
            days[day] = {"sha256":checksum}
            (self.site/folder/(day+".json")).write_bytes(b"[]")
        info = dict(folder=folder, transport="json", issued="2026-12-27", cutoff="2026-12-16",
                    timezone="America/New_York", stations=[{"id":str(i)} for i in range(424)], days=days)
        self.index = self.site/"index.html"
        self.index.write_text(json.dumps(names)+"const issue="+json.dumps(info)+";</script>")

    def test_install_and_rollback(self):
        release.install(self.site, self.dest)
        first = self.index.read_bytes()
        self.index.write_bytes(b"new"+first)
        release.install(self.site, self.dest)
        self.assertEqual((self.dest/"index.html").read_bytes(), b"new"+first)
        self.index.write_bytes(first)
        release.install(self.site, self.dest)
        self.assertEqual(release.check(self.dest),release.check(self.site))

    def test_private_file_rejected(self):
        (self.site/"forecast.npz").write_bytes(b"private")
        with self.assertRaisesRegex(ValueError,"Unexpected files"):
            release.install(self.site,self.dest)
        self.assertFalse(self.dest.exists())

    def test_corruption_rejected(self):
        next(self.site.glob("*/*.json")).write_text("changed")
        with self.assertRaisesRegex(ValueError,"Invalid forecast day"):
            release.install(self.site,self.dest)
        self.assertFalse(self.dest.exists())
