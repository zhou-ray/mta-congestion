"""Verify the published aggregate reports without local ridership files."""
import csv
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / 'results/snapshot'


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


class SnapshotTest(unittest.TestCase):
    def test_fare_keys_account_for_both_snapshots(self):
        audit = {r['month']: r for r in rows(ROOT / 'source_counts.csv')}
        comparison = rows(SNAPSHOT / 'reconciliation.csv')
        self.assertEqual(len(comparison), 39)
        self.assertEqual({r['period'] for r in comparison}, set(audit))
        for row in comparison:
            expected = audit[row['period']]
            shared = int(row['matched'])
            self.assertEqual(shared + int(row['original_only']), int(expected['clean_rows']))
            self.assertEqual(shared + int(row['fresh_only']), int(expected['source_rows']))

    def test_coverage_and_versions(self):
        quality = rows(SNAPSHOT / 'quality.csv')
        files = json.loads((SNAPSHOT / 'source.json').read_text())['files']
        manifest = json.loads((ROOT / 'results/retrospective/manifest.json').read_text())
        self.assertEqual(len(quality), 48)
        self.assertEqual(len(files), 48)
        self.assertEqual(len(manifest['parquet_sha256']), 48)
        for r in quality:
            year, month = map(int, r['period'].split('-'))
            partition = f'year={year}/month={month}/data.parquet'
            self.assertIn(partition, manifest['parquet_sha256'])
            file = files['data/source/' + partition]
            self.assertEqual(file['rows'], int(r['fare_rows']))
            self.assertEqual(file['unknown_transfers'], int(r['bad_transfers']))
            self.assertEqual(int(r['bad_counts']), 0)
        by_hour = rows(SNAPSHOT / 'by_hour.csv')
        stations = rows(SNAPSHOT / 'stations.csv')
        for field in ['observed', 'missing']:
            self.assertEqual(sum(int(r[field]) for r in by_hour),
                             sum(int(r[field]) for r in stations))
