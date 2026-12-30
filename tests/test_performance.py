import json
import unittest
from scripts.performance import render
from scripts.prospective import Report


class PerformancePage(unittest.TestCase):
    def payload(self, report):
        html = render(report.markdown('2026-12-16')).decode()
        return json.JSONDecoder().raw_decode(html.split('const report=',1)[1])[0]

    def test_waiting(self):
        self.assertEqual(self.payload(Report()),dict(cutoff='2026-12-16',count=0,groups={}))

    def test_metrics_and_escaping(self):
        report = Report()
        report.issues.append('2026-12-27')
        report.groups['Latest forecast','Network'] += [4,100,20,40,3,80]
        report.groups['Borough','</script>'] += [1,0,1,0,0,0]
        data = self.payload(report)
        self.assertEqual(data['groups']['Latest forecast'][0][2:],
                         ['5.00','10.00','+50.0%','20.0%','40.0%','75.0%','20.0'])
        self.assertEqual(data['groups']['Borough'][0][5],'—')
        self.assertNotIn(b'["</script>',render(report.markdown('2026-12-16')))

    def test_invalid_report(self):
        with self.assertRaises(ValueError):
            render('MTA observations through **2026-12-16** · 1 issues with matches')
