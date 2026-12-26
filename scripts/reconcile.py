"""Compare validated monthly snapshots on exact fare keys."""
import csv
from pathlib import Path
import argparse
import duckdb
from src.fetcher import KEY


def compare(old, new, out):
    with duckdb.connect() as db, out.open("w") as stream:
        db.execute("SET memory_limit='3GB'")
        writer = csv.writer(stream, lineterminator="\n")
        for i, path in enumerate(sorted(old.glob("year=*/month=*/data.parquet"))):
            fresh = new / path.relative_to(old)
            for view, file in [('a',path),('b',fresh)]:
                db.read_parquet(str(file)).create_view(view, replace=True)
            result = db.execute(f"""
                WITH overlap AS (
                  SELECT * FROM b WHERE transit_timestamp <= (SELECT max(transit_timestamp) FROM a)
                )
                SELECT strftime(min(transit_timestamp),'%Y-%m') AS period,
                  countif(b.ridership IS NULL) AS original_only,
                  countif(a.ridership IS NULL) AS fresh_only,
                  countif(a.ridership IS NOT NULL AND b.ridership IS NOT NULL) AS matched,
                  countif(a.ridership != b.ridership OR a.transfers != b.transfers) AS revised_counts,
                  countif(a.ridership IS NOT NULL AND b.ridership IS NOT NULL AND
                    (a.station_complex,a.borough,a.latitude,a.longitude) IS DISTINCT FROM
                    (b.station_complex,b.borough,b.latitude,b.longitude)) AS revised_metadata,
                  sum(a.ridership) AS original_entries, sum(b.ridership) AS fresh_entries,
                  countif(b.ridership IS NULL AND fare_class_category LIKE '% - Other') AS removed_other,
                  countif(a.ridership IS NULL AND fare_class_category LIKE '% - Employee') AS added_employee,
                  countif(a.ridership != b.ridership) AS changed_entries,
                  countif(a.transfers != b.transfers) AS changed_transfers
                FROM a FULL JOIN overlap b USING ({','.join(KEY)})
            """)
            if not i:
                writer.writerow([c[0] for c in result.description])
            writer.writerow(result.fetchone())
            stream.flush()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument("original", type=Path)
    args = parser.parse_args()
    compare(args.original, Path("data/source"), Path("results/snapshot/reconciliation.csv"))
