"""Refresh complete source months. A failed page never reaches a live partition."""
from datetime import date, datetime, timedelta

import polars as pl
import requests

from src.config import APP_TOKEN, PAGE_SIZE
from src.writer import atomic_file, get_watermark, partition_path, set_watermark

KEY = ["transit_timestamp", "station_complex_id", "transit_mode", "payment_method",
       "fare_class_category"]
NUMERIC = ["ridership", "transfers", "latitude", "longitude"]


def query(url, **params):
    headers = {"X-App-Token": APP_TOKEN} if APP_TOKEN else {}
    response = requests.get(url, params=params, headers=headers, timeout=(10, 120))
    response.raise_for_status()
    return response.json()


def summary(url, where):
    row, = query(url, **{"$where": where, "$select": "count(*) as n,max(transit_timestamp) as latest"})
    return int(row["n"]), datetime.fromisoformat(row["latest"]) if row.get("latest") else None


def download(url, where, count):
    pages = []
    for offset in range(0, count, PAGE_SIZE):
        rows = query(url, **{"$where": where, "$order": "transit_timestamp,:id",
                             "$limit": PAGE_SIZE, "$offset": offset})
        if len(rows) != min(PAGE_SIZE, count - offset):
            raise ValueError(f"Unexpected page size at offset {offset}")
        pages.append(pl.DataFrame(rows, infer_schema_length=None).select(
            pl.col("transit_timestamp").str.to_datetime("%Y-%m-%dT%H:%M:%S%.f"),
            pl.col("transit_mode", "station_complex_id", "station_complex", "borough",
                   "payment_method", "fare_class_category").cast(pl.String),
            pl.col(NUMERIC).cast(pl.Float64),
        ))
    return pl.concat(pages)


def validate_counts(frame):
    """Transfers are a subset of entries and never a model input."""
    entries, transfers = pl.col("ridership"), pl.col("transfers")
    if frame.filter(entries.is_null() | ~entries.is_finite() | (entries < 0)).height:
        raise ValueError("Invalid ridership")
    valid = transfers.is_finite() & transfers.is_between(0, entries)
    return frame.with_columns(pl.when(valid).then(transfers).otherwise(None).alias("transfers"))


def refresh_month(url, start, end, force=False, *, destination=None, loader=None):
    where = f"transit_timestamp >= '{start}' and transit_timestamp < '{end}'"
    count, latest = summary(url, where)
    path = destination or partition_path(start)
    if not count or latest is None:
        raise ValueError(f"Empty source month {start}")
    if path.exists() and not force:
        try:
            local = pl.scan_parquet(path).select(
                pl.len(), pl.col("transit_timestamp").max(), pl.struct(KEY).n_unique().alias("unique_keys")
            ).collect().row(0)
            if local == (count, latest, count):
                return latest
        except (pl.exceptions.ComputeError, pl.exceptions.ColumnNotFoundError, pl.exceptions.SchemaError):
            pass  # Replace unreadable partitions only after validating the download.

    frame = (loader or download)(url, where, count)
    times = frame["transit_timestamp"]
    if (frame.height != count or times.max() != latest or times.min().date() < start
            or latest.date() >= end or frame.select(KEY).null_count().row(0) != (0,) * len(KEY)
            or frame.n_unique(KEY) != count):
        raise ValueError(f"Incomplete or duplicate source data for {start}")
    frame = validate_counts(frame)
    if summary(url, where) != (count, latest):
        raise ValueError(f"Source changed while reading {start}, retry")
    with atomic_file(path) as tmp:
        frame.write_parquet(tmp)
    print(f"{start:%Y-%m}: wrote {count:,} rows")
    return latest


def sync(url, start, end, *, incremental=False, force=False):
    """Exclusive end month. Revisit the checkpoint month and the month before it."""
    if start.day != 1 or end.day != 1 or start >= end:
        raise ValueError("Expected an increasing range of month boundaries")
    mark = get_watermark() if incremental else None
    previous = datetime.fromisoformat(mark) if mark else None
    overlap = end
    if previous:
        overlap = (previous.date().replace(day=1) - timedelta(days=1)).replace(day=1)
    while start < end:
        stop = (start + timedelta(days=32)).replace(day=1)
        latest = refresh_month(url, start, stop, force or start >= overlap)
        if incremental and (not previous or latest > previous):
            set_watermark(latest)
            previous = latest
        start = stop
