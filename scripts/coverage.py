"""Summarize observed station hours without imputing missing counts."""
from pathlib import Path
from src.query import get_connection


def report():
    folder = Path('results/snapshot')
    with get_connection() as db:
        db.execute("""
            CREATE TEMP TABLE hours AS
            SELECT station_complex_id id, transit_timestamp t,
                   any_value(station_complex) AS name, sum(ridership) entries
            FROM ridership GROUP BY 1,2
        """)
        db.sql("""
            WITH bounds AS (SELECT count(distinct t) AS possible FROM hours)
            SELECT id, arg_max(name,t) AS station, count(*) AS observed,
                   (SELECT possible FROM bounds) - count(*) AS missing,
                   countif(hour(t) BETWEEN 6 AND 21) AS daytime_observed,
                   max(entries) AS peak_entries, min(t) AS first_hour, max(t) AS last_hour
            FROM hours GROUP BY id ORDER BY missing DESC,id
        """).write_csv(str(folder / 'stations.csv'), header=True)
        db.sql("""
            SELECT id, name, t, entries FROM hours ORDER BY entries DESC, t, id LIMIT 25
        """).write_csv(str(folder / 'peaks.csv'), header=True)
        db.sql("""
            WITH ticks AS (SELECT t, count(*) AS n FROM hours GROUP BY t)
            SELECT hour(t) AS local_hour, count(*) AS system_hours, sum(n) AS observed,
                   count(*)*(SELECT count(distinct id) FROM hours)-sum(n) AS missing
            FROM ticks GROUP BY 1 ORDER BY 1
        """).write_csv(str(folder / 'by_hour.csv'), header=True)


if __name__ == '__main__':
    report()
