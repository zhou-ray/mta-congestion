"""Fetch monthly source CSVs for a separate December 2026 snapshot checkout."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import time
from pathlib import Path
import polars as pl
import requests
from src import fetcher
from src.config import HISTORICAL_URL, CURRENT_URL, APP_TOKEN
from src.writer import partition_path, atomic_file


def csv_download(url, where, count):
    cols = fetcher.KEY + ['station_complex','borough'] + fetcher.NUMERIC
    params = {'$select':','.join(cols),'$where':where,'$limit':count}
    headers = {'X-App-Token':APP_TOKEN} if APP_TOKEN else {}
    with requests.get(url.replace('.json','.csv'),params=params,headers=headers,
                      timeout=(15,240)) as r:
        r.raise_for_status()
        frame = pl.read_csv(r.content, infer_schema=False)
    return frame.select(pl.col('transit_timestamp').str.to_datetime(),
                        pl.col(*cols[1:7]),pl.col(fetcher.NUMERIC).cast(pl.Float64))


def refresh(start):
    url = HISTORICAL_URL if start.year < 2025 else CURRENT_URL
    end = (start + timedelta(days=32)).replace(day=1)
    for attempt in range(3):
        try:
            path = Path('data/source') / partition_path(start).relative_to(Path.cwd() / 'data/raw')
            if path.exists():
                return
            where = f"transit_timestamp >= '{start}' and transit_timestamp < '{end}'"
            count, latest = fetcher.summary(url, where)
            frame = csv_download(url, where, count)
            if not count or frame.height != count or frame['transit_timestamp'].max() != latest:
                raise ValueError("Source count or timestamp mismatch")
            if frame.n_unique(fetcher.KEY) != count or frame.select(fetcher.KEY).null_count().row(0) != (0,)*5:
                raise ValueError("Invalid fare keys")
            with atomic_file(path) as tmp:
                frame.write_parquet(tmp)
            print(start,count,flush=True)
            return
        except Exception as e:
            print(start,str(e)[:300],flush=True)
            time.sleep(10*(attempt+1))
    return start


if __name__ == '__main__':
    months = [date(y,m,1) for m in range(1,13) for y in range(2023,2027)]
    with ThreadPoolExecutor(5) as pool:
        failed = list(filter(None,pool.map(refresh,months)))
    if failed:
        raise SystemExit(str(failed))
