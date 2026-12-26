"""Compare equivalent monthly CSV exports and Parquet. Does not write to data/raw."""
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from src.config import RAW_DATA_PATH


def benchmark():
    files = sorted(Path(RAW_DATA_PATH).glob("year=*/month=*/data.parquet"))
    if not files:
        raise FileNotFoundError("No monthly partitions found")
    sizes = dict(files=len(files), parquet_bytes=sum(f.stat().st_size for f in files),
                 csv_bytes=0, rows=0)
    with TemporaryDirectory() as folder, duckdb.connect() as db:
        csv = Path(folder) / "sample.csv"
        for path in files:
            table = db.read_parquet(str(path), hive_partitioning=False)
            table.write_csv(str(csv), header=True, overwrite=True)
            sizes["csv_bytes"] += csv.stat().st_size
            sizes["rows"] += table.count("*").fetchone()[0]
        sizes["size_reduction"] = 1 - sizes["parquet_bytes"] / sizes["csv_bytes"]

        path = Path(RAW_DATA_PATH) / "year=2025/month=1/data.parquet"
        table = db.read_parquet(str(path), hive_partitioning=False)
        table.write_csv(str(csv), header=True, overwrite=True)
        table.create_view("pq")
        db.read_csv(str(csv), header=True, dtype={"station_complex_id": "VARCHAR"}).create_view("flat")
        db.read_parquet([str(f) for f in files], hive_partitioning=True).create_view("network")
        sql = """SELECT station_complex_id, transit_timestamp, sum(ridership)
                 FROM {} GROUP BY ALL"""
        queries = {"csv_month": sql.format("flat"), "parquet_month": sql.format("pq"),
                   "hive_month": sql.format("network WHERE year=2025 AND month=1"),
                   "network_by_borough": "SELECT borough, sum(ridership) FROM network GROUP BY 1"}
        warm = {name: sorted(db.execute(q).fetchall()) for name, q in queries.items()}
        if not warm["parquet_month"] == warm["csv_month"] == warm["hive_month"]:
            raise ValueError("Station-hour results differ")
        sizes["station_hours"] = len(warm["parquet_month"])
        del warm
        times = {k: [] for k in queries}
        for i in range(5):
            for name in (list(queries) if i % 2 == 0 else reversed(queries)):
                start = perf_counter()
                db.execute(queries[name]).fetchall()
                times[name].append(round(1000 * (perf_counter() - start), 2))
        sizes["median_ms"] = {k: median(v) for k, v in times.items()}
        sizes["trials_ms"] = times
    return sizes


if __name__ == "__main__":
    print(json.dumps(benchmark(), indent=2))
