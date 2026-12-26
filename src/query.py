import os
import duckdb
import pandas as pd
from src.config import RAW_DATA_PATH

# Note: parameters are not sanitized — safe for internal use only

# Resolve path relative to project root, not the calling file
PARQUET_PATH = RAW_DATA_PATH

def get_connection() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    conn.execute(f"""
        CREATE OR REPLACE VIEW ridership AS
        SELECT *
        FROM read_parquet('{PARQUET_PATH}/**/*.parquet', hive_partitioning=true)
    """)
    return conn

def get_hourly_ridership(station_id: str = None, start: str = None, end: str = None) -> pd.DataFrame:
    """
    Get hourly ridership, optionally filtered by station and date range.
    Returns a DataFrame with transit_timestamp and ridership.
    """
    conn = get_connection()

    filters, params = [], []
    for condition, value in [("station_complex_id = ?", station_id),
                             ("transit_timestamp >= ?", start),
                             ("transit_timestamp < ?", end)]:
        if value is not None:
            filters.append(condition)
            params.append(value)

    where = f"WHERE {' AND '.join(filters)}" if filters else ""

    return conn.execute(f"""
        SELECT 
            transit_timestamp,
            station_complex_id,
            SUM(ridership) as ridership
        FROM ridership
        {where}
        GROUP BY transit_timestamp, station_complex_id
        ORDER BY transit_timestamp ASC
    """, params).df()


def get_busiest_stations(start: str = None, end: str = None, limit: int = 10) -> pd.DataFrame:
    """Get the top stations by total ridership."""
    conn = get_connection()

    filters = []
    if start:
        filters.append(f"transit_timestamp >= '{start}'")
    if end:
        filters.append(f"transit_timestamp < '{end}'")

    where = f"WHERE {' AND '.join(filters)}" if filters else ""

    return conn.execute(f"""
        SELECT 
            station_complex_id, arg_max(station_complex, transit_timestamp) AS station_complex,
            borough,
            SUM(ridership) as total_ridership
        FROM ridership
        {where}
        GROUP BY station_complex_id, borough
        ORDER BY total_ridership DESC
        LIMIT {limit}
    """).df()


def get_ridership_by_hour(start: str = None, end: str = None) -> pd.DataFrame:
    """Get average ridership by hour of day across all stations."""
    conn = get_connection()

    filters = []
    if start:
        filters.append(f"transit_timestamp >= '{start}'")
    if end:
        filters.append(f"transit_timestamp < '{end}'")

    where = f"WHERE {' AND '.join(filters)}" if filters else ""

    return conn.execute(f"""
        SELECT 
            HOUR(transit_timestamp) as hour_of_day,
            AVG(ridership) as avg_ridership,
            SUM(ridership) as total_ridership
        FROM ridership
        {where}
        GROUP BY hour_of_day
        ORDER BY hour_of_day ASC
    """).df()


def get_ridership_by_borough(start: str = None, end: str = None) -> pd.DataFrame:
    """Get total ridership broken down by borough."""
    conn = get_connection()

    filters = []
    if start:
        filters.append(f"transit_timestamp >= '{start}'")
    if end:
        filters.append(f"transit_timestamp < '{end}'")

    where = f"WHERE {' AND '.join(filters)}" if filters else ""

    return conn.execute(f"""
        SELECT
            borough,
            SUM(ridership) as total_ridership,
            COUNT(*) as records
        FROM ridership
        {where}
        GROUP BY borough
        ORDER BY total_ridership DESC
    """).df()
    
def get_ridership_by_day_of_week(start: str = None, end: str = None) -> pd.DataFrame:
    """Get average ridership broken down by day of week and hour."""
    conn = get_connection()

    filters = []
    if start:
        filters.append(f"transit_timestamp >= '{start}'")
    if end:
        filters.append(f"transit_timestamp < '{end}'")

    where = f"WHERE {' AND '.join(filters)}" if filters else ""

    return conn.execute(f"""
        SELECT 
            DAYOFWEEK(transit_timestamp) as day_of_week,
            DAYNAME(transit_timestamp) as day_name,
            HOUR(transit_timestamp) as hour_of_day,
            AVG(ridership) as avg_ridership
        FROM ridership
        {where}
        GROUP BY day_of_week, day_name, hour_of_day
        ORDER BY day_of_week, hour_of_day
    """).df()
