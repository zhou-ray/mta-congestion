"""Replay the retained 2025 feed locally. Only temporary destinations are writable."""
import json
import sys
from contextlib import redirect_stdout
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import polars as pl

from src import fetcher, writer
from src.config import RAW_DATA_PATH


def source(month):
    return Path(RAW_DATA_PATH) / "year=2025" / f"month={month}" / "data.parquet"


def replay(root, incremental):
    stats = dict(requests=0, data_rows=0, json_bytes=0)
    page_source = None
    downloaded = []

    def query(url, **params):
        nonlocal page_source
        month = date.fromisoformat(params["$where"].split("'")[1]).month
        path = source(month)
        if "$select" in params:
            n, last = pl.scan_parquet(path).select(pl.len(), pl.col("transit_timestamp").max()).collect().row(0)
            body = json.dumps([dict(n=str(n), latest=last.isoformat())])
        else:
            offset = params["$offset"]
            if offset == 0:
                downloaded.append(month)
                page_source = pl.read_parquet(path)
            page = page_source.slice(offset, params["$limit"])
            body = page.with_columns(pl.col("transit_timestamp").dt.strftime("%Y-%m-%dT%H:%M:%S.000"),
                                     pl.col(fetcher.NUMERIC).cast(pl.String)).write_json()
            stats["data_rows"] += page.height
        stats["requests"] += 1
        stats["json_bytes"] += len(body.encode())
        return json.loads(body)

    with patch.multiple(writer, RAW_DATA_PATH=root, CACHE_PATH=root), \
         patch.multiple(fetcher, query=query, PAGE_SIZE=50000):
        if incremental:
            writer.set_watermark(datetime(2025, 11, 30, 23))
        start = perf_counter()
        fetcher.sync("offline", date(2025, 1, 1), date(2026, 1, 1),
                     incremental=True, force=not incremental)
        stats["seconds"] = round(perf_counter() - start, 3)
        if writer.get_watermark() != "2025-12-31T23:00:00":
            raise ValueError("Unexpected watermark")
        for month in range(1, 13):
            expected = pl.read_parquet(source(month))
            saved = pl.read_parquet(writer.partition_path(date(2025, month, 1)))
            if not saved.select(expected.columns).equals(expected):
                raise ValueError(f"Replay mismatch in month {month}")
    if downloaded != (list(range(10, 13)) if incremental else list(range(1, 13))):
        raise ValueError(f"Unexpected downloads: {downloaded}")
    return dict(stats, months=downloaded)


if __name__ == "__main__":
    with TemporaryDirectory() as folder, redirect_stdout(sys.stderr):
        root = Path(folder)
        full = replay(root, False)
        # Start the second run with the first eleven verified months.
        (root / "year=2025/month=12/data.parquet").unlink()
        update = replay(root, True)
        result = dict(full=full, incremental=update,
                      byte_reduction=1-update["json_bytes"]/full["json_bytes"])
    if sys.platform in ("darwin", "linux"):
        import resource
        result["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (
            1 if sys.platform == "darwin" else 1024)
    print(json.dumps(result, indent=2))
