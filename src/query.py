"""Parameterized DuckDB queries over monthly Parquet partitions."""
from pathlib import Path

import duckdb

from src.config import RAW_DATA_PATH

PARQUET_PATH = RAW_DATA_PATH


def get_connection(root=None):
    pattern = Path(root or PARQUET_PATH) / "**/*.parquet"
    db = duckdb.connect()
    db.read_parquet(str(pattern), hive_partitioning=True).create_view("ridership")
    return db


def _query(sql, start, end, station_id=None, limit=None, root=None):
    conditions, params = [], []
    for predicate, value in [("transit_timestamp >= ?", start),
                             ("transit_timestamp < ?", end),
                             ("station_complex_id = ?", station_id)]:
        if value is not None:
            conditions.append(predicate)
            params.append(value)
    where = "WHERE " + " AND ".join(conditions) if conditions else ""
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    with get_connection(root) as db:
        return db.execute(sql.format(where=where), params).df()


def get_hourly_ridership(station_id=None, start=None, end=None, *, root=None):
    return _query("""
        SELECT transit_timestamp, station_complex_id, sum(ridership) AS ridership
        FROM ridership {where}
        GROUP BY transit_timestamp, station_complex_id ORDER BY transit_timestamp
    """, start, end, station_id, root=root)


def get_busiest_stations(start=None, end=None, limit=10):
    return _query("""
        SELECT station_complex_id, arg_max(station_complex, transit_timestamp) AS station_complex,
               borough, sum(ridership) AS total_ridership
        FROM ridership {where}
        GROUP BY station_complex_id, borough ORDER BY total_ridership DESC
    """, start, end, limit=limit)


def get_ridership_by_borough(start=None, end=None):
    return _query("""
        SELECT borough, sum(ridership) AS total_ridership, count(*) AS records
        FROM ridership {where} GROUP BY borough ORDER BY total_ridership DESC
    """, start, end)


def get_ridership_by_hour(start=None, end=None):
    return _query("""
        SELECT hour(transit_timestamp) AS hour_of_day, avg(ridership) AS avg_ridership,
               sum(ridership) AS total_ridership
        FROM ridership {where} GROUP BY hour_of_day ORDER BY hour_of_day
    """, start, end)


def get_ridership_by_day_of_week(start=None, end=None):
    return _query("""
        SELECT dayofweek(transit_timestamp) AS day_of_week, dayname(transit_timestamp) AS day_name,
               hour(transit_timestamp) AS hour_of_day, avg(ridership) AS avg_ridership
        FROM ridership {where} GROUP BY ALL ORDER BY day_of_week, hour_of_day
    """, start, end)
