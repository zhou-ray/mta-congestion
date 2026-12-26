"""Validate the complete December 2026 extraction before training."""
from datetime import date, timedelta
from pathlib import Path
import json
import polars as pl
import requests
from src.fetcher import validate_counts, KEY
from src.writer import atomic_file, partition_path
from scripts.experiment import digest

VERSIONS = {'wujg-7c2s': 1797044022, '5wq4-mkjj': 1798045024}


def check_versions():
    for dataset, expected in VERSIONS.items():
        response = requests.get(f'https://data.ny.gov/api/views/{dataset}.json', timeout=45)
        response.raise_for_status()
        if response.json()['rowsUpdatedAt'] != expected:
            raise ValueError(f'Source version changed for {dataset}')


def build():
    check_versions()
    files = sorted(Path('data/source').glob('year=*/month=*/data.parquet'))
    if len(files) != 48:
        raise ValueError('Expected all 48 source partitions')
    manifest = {}
    for path in files:
        frame = pl.read_parquet(path)
        t = frame['transit_timestamp']
        start = t.min().date().replace(day=1)
        end = (start + timedelta(days=32)).replace(day=1)
        if start == date(2026, 12, 1):
            end = date(2026, 12, 17)
        target = partition_path(start)
        if (start.year not in range(2023,2027) or path.parts[-3:] != target.parts[-3:]
                or t.max().date() >= end or t.dt.date().n_unique() != (end-start).days
                or t.dt.truncate('1h').ne(t).any() or frame.n_unique(KEY) != frame.height
                or any(frame.select(KEY).null_count().row(0))):
            raise ValueError(f'Invalid partition {path}')
        clean = validate_counts(frame)
        with atomic_file(target) as tmp:
            clean.write_parquet(tmp)
        manifest[str(path)] = dict(sha256=digest(path), rows=frame.height,
                                   unknown_transfers=clean['transfers'].null_count())
    Path('results/snapshot/source.json').write_text(json.dumps(
        dict(rowsUpdatedAt=VERSIONS, files=manifest), indent=2)+'\n')


if __name__ == '__main__':
    build()
