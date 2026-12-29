import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from scripts import monitor as m

NOW = datetime.fromisoformat('2027-01-01T03:23:00+00:00')


class Monitoring(unittest.TestCase):
    def test_midnight_grace(self):
        self.assertEqual(str(m.due(NOW)), '2026-12-31')
        self.assertEqual(str(m.due(NOW-timedelta(hours=4))), '2026-12-28')

    def test_failed_missed_and_recovered(self):
        run = dict(status='completed', event='schedule', html_url='url',
                   conclusion='success', created_at='2026-12-28T12:47:00Z')
        failed = dict(run, conclusion='failure', created_at='2026-12-31T12:47:00Z')
        for runs in ([], [run], [failed, run]):
            with self.assertRaises(ValueError):
                m.refresh_status(runs, m.due(NOW))
        retry = dict(failed, event='workflow_dispatch', conclusion='success')
        self.assertIn('workflow_dispatch', m.refresh_status([retry, failed], m.due(NOW)))

    def test_coverage_and_staleness(self):
        info = dict(issued='2026-12-31T13:00:00Z', through='2026-12-16T23:00:00-05:00',
                    cutoff='2026-12-16', supported=99, eligible=100)
        self.assertIn('99.00%', m.coverage(info, NOW))
        for change in [dict(supported=98), dict(issued='2026-12-28T13:00:00Z'),
                       dict(through='2026-12-01T23:00:00-05:00')]:
            with self.assertRaises(ValueError):
                m.coverage(info | change, NOW)

    def test_failure_does_not_hide_other_checks(self):
        with patch.object(m,'refresh',side_effect=ValueError('failed')), patch.object(m,'feed'), \
                patch.object(m,'publication') as live, patch.dict(m.os.environ,clear=True), \
                patch('builtins.print'), self.assertRaises(SystemExit):
            try:
                m.main()
            finally:
                live.assert_called_once()
