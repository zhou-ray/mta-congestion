"""Profile source anomalies and missing station-hours, one month at a time."""
import csv
from pathlib import Path
import duckdb


def profile(root, output):
    with duckdb.connect() as db, output.open('w') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        for i, path in enumerate(sorted(root.glob('year=*/month=*/data.parquet'))):
            db.read_parquet(str(path)).create_view('fares', replace=True)
            rows = db.sql("""
                WITH hours AS (
                    SELECT station_complex_id, transit_timestamp, count(*) n, sum(ridership) entries,
                      min(ridership) smallest, max(ridership) largest,
                      countif(ridership IS NULL OR NOT isfinite(ridership) OR ridership<0) bad_counts,
                      countif(transfers IS NULL OR NOT isfinite(transfers) OR
                              transfers NOT BETWEEN 0 AND ridership) bad_transfers
                    FROM fares GROUP BY ALL
                )
                SELECT strftime(min(transit_timestamp),'%Y-%m') AS period,
                  sum(n) AS fare_rows, sum(entries) AS entries, min(smallest) AS min_fare,
                  max(largest) AS max_fare, max(entries) AS peak_hour, sum(bad_counts) AS bad_counts,
                  sum(bad_transfers) AS bad_transfers, countif(bad_counts>0) AS affected_hours,
                  count(distinct station_complex_id) AS stations, count(*) AS hours_seen,
                  count(distinct transit_timestamp) AS system_hours,
                  min(transit_timestamp) AS start_hour, max(transit_timestamp) AS last_hour
                FROM hours
            """)
            if not i:
                writer.writerow(rows.columns)
            writer.writerow(rows.fetchone())


if __name__ == '__main__':
    profile(Path('data/source'), Path('results/snapshot/quality.csv'))
