import base64
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from scripts import network_forecast as net, publish_demand as publish
from scripts.prospective import Report


class Prospective(unittest.TestCase):
    def test_rolling_archive(self):
        with TemporaryDirectory() as tmp, patch.object(net,'ARCHIVE',Path(tmp)), \
                patch.object(net,'IDS',net.IDS[:1]):
            root = Path(tmp)
            for day, prediction in [('2026-12-27', 5), ('2026-12-28', 10)]:
                folder = root/day
                folder.mkdir()
                dates = pd.date_range(pd.Timestamp(day)+pd.Timedelta(days=1), periods=90)
                values = np.full((90,1,24,6), np.nan)
                values[:,0,0] = [prediction,8,4,13,52,2]
                path = folder/'forecast.npz'
                np.savez(path, dates=dates.to_numpy(), ids=net.IDS.to_numpy(dtype=str), values=values)
                info = dict(first=str(dates[0].date()), issued=day+'T18:00:00-05:00',
                            archive_sha256=net.digest(path))
                (folder/'manifest.json').write_bytes(net.encode(info))
            actual = np.full((3,1,24),np.nan)
            actual[:2,0,0] = [5,15]
            net.update_scores(actual, pd.Timestamp('2026-12-27'))
            report = root/'performance.md'
            self.assertIn('Waiting', report.read_text())
            net.update_scores(actual, pd.Timestamp('2026-12-30'))
            text = report.read_text()
            self.assertIn('Network | 2 | 2.50 | 5.00 | +50.0% | 25.0% | 50.0% | 50.0% | 9.0',text)
            self.assertIn('01–07 | 3 | 5.00',text)
            self.assertIn('Under 100 | 2', text)
            self.assertIn('2026-12-28 | 2', text)
            self.assertIn(net.META.loc[net.IDS[0],'borough']+' | 2', text)
            self.assertEqual(len(list((root/'scores').glob('*.json'))),2)

    def test_horizons_zero_denominators_and_order(self):
        report = Report()
        dates = pd.date_range('2026-12-28',periods=90)
        zero = np.zeros(90)
        args = ('2026-12-27', dates, np.ones((90,1,1),bool), zero, zero, zero,
                zero==0, zero, np.array(['Queens']))
        report.add(*args)
        self.assertEqual([int(v[0]) for (s,_),v in report.groups.items() if s=='Lead days'],
                         [7,7,16,30,30])
        self.assertIn('Weekly MAE',report.markdown('2027-03-27'))
        self.assertIn('— | — | —',report.markdown('2027-03-27'))
        with self.assertRaises(ValueError):
            report.add(*args)

    def test_skip_identical_report(self):
        with patch.object(Path,'read_bytes',return_value=b'same'), patch.object(publish,'api') as api:
            api.return_value = dict(content=base64.b64encode(b'same'),sha='old')
            publish.publish_report()
            self.assertEqual(api.call_count,1)
            api.return_value['content'] = base64.b64encode(b'old')
            publish.publish_report()
            self.assertIn('sha=old',api.call_args.args)
