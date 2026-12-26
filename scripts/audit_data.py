"""Inspect monthly Parquet files without modifying them."""
from src.query import get_connection

if __name__ == "__main__":
    db = get_connection()
    print(db.sql("""
        SELECT transit_mode, count(distinct station_complex_id) stations, count(*) AS n,
               min(ridership) smallest, max(ridership) largest,
               countif(ridership IS NULL OR NOT isfinite(ridership) OR ridership < 0
                    OR transfers NOT BETWEEN 0 AND ridership
                    OR station_complex_id IS NULL OR transit_timestamp IS NULL
                    OR date_trunc('hour', transit_timestamp) != transit_timestamp
                    OR year != year(transit_timestamp) OR month != month(transit_timestamp)) invalid, countif(transfers IS NULL) unknown_transfers
        FROM ridership GROUP BY 1
    """).fetchall())
    print("Missing system hours", db.sql("""
        WITH bounds AS (SELECT min(transit_timestamp) lo, max(transit_timestamp) hi FROM ridership)
        SELECT t FROM bounds, generate_series(lo, hi, INTERVAL 1 HOUR) AS hours(t)
        EXCEPT SELECT transit_timestamp FROM ridership
    """).fetchall())
    print("month rows extra_keys conflicting_keys days hours station_hours")
    for year, month in db.sql("SELECT DISTINCT year, month FROM ridership ORDER BY ALL").fetchall():
        result = db.execute("""
            WITH fares AS (
                SELECT transit_timestamp t, station_complex_id, transit_mode,
                    payment_method, fare_class_category, count(*) n,
                    min((ridership,transfers)) != max((ridership,transfers)) disagreement
                FROM ridership WHERE year=? AND month=? GROUP BY ALL
            )
            SELECT sum(n), sum(n-1), countif(disagreement), count(distinct t::date),
                   count(distinct t), count(distinct (station_complex_id,t)) FROM fares
        """, [year, month]).fetchone()
        print(f"{year}-{month:02}", *result)
