"""Rebuild demand readiness tables from the pinned retrospective snapshot."""
import json
from pathlib import Path

import numpy as np
import pandas as pd

from scripts.experiment import manifest
from scripts.forecast import observations
from src.features import STATION, TIME, ZONE
from src.query import get_connection

OUT = Path("results/demand")


def clock(start, stop):
    hours = pd.date_range(start, stop, freq="h", inclusive="left")
    return hours[hours.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()]


def gaps(series):
    """Return inclusive bounds for every contiguous run of missing eligible slots."""
    edges = np.diff(np.r_[0, np.isnan(series), 0])
    return zip(np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)-1)


def audit():
    expected = json.loads(Path("results/retrospective/manifest.json").read_text())
    current = manifest()
    for key in ("parquet_sha256", "bundle_sha256"):
        if current[key] != expected[key]:
            raise ValueError(f"Snapshot mismatch for {key}")
    with get_connection() as db:
        meta = db.execute("""
            SELECT DISTINCT station_complex_id AS id, transit_mode AS mode,
                   latitude, longitude, borough FROM ridership ORDER BY id
        """).df().set_index("id")
        print(db.execute("""SELECT count(*), min(ridership), sum(ridership),
            count(*) FILTER (WHERE ridership IS NULL OR ridership < 0
            OR ridership != floor(ridership) OR NOT isfinite(ridership)) FROM ridership""").fetchone())
    points = pd.DataFrame(json.loads(Path("visualizations/station_data.json").read_text()))
    points = points.set_index("id")
    if not meta.index.is_unique or not points.index.is_unique:
        raise ValueError("Non-unique station metadata")
    if set(points.index) != set(meta.index):
        raise ValueError("Map ID mismatch")
    points = points.loc[meta.index]
    meta["name"] = points.name
    meta["map_ok"] = (meta.latitude.between(40.4, 41) & meta.longitude.between(-74.3, -73.6)
                      & ((meta.latitude-points.lat).abs() < 1e-6)
                      & ((meta.longitude-points.lon).abs() < 1e-6)
                      & (meta.borough == points.borough))
    meta["shared_point"] = meta.duplicated(["latitude", "longitude"], keep=False)
    cuts = json.loads(Path("visualizations/forecast_data.json").read_text())["stations"]
    hours = clock("2023-01-01", "2026-12-17")
    grid = np.full((len(hours), len(meta)), np.nan, dtype=np.float32)
    for year in range(2023, 2027):
        df = observations(pd.Timestamp(year, 1, 1).date(),
                          min(pd.Timestamp(year+1, 1, 1), pd.Timestamp("2026-12-17")).date(),
                          {k: v["threshold"] for k, v in cuts.items()})
        t, s = hours.get_indexer(df[TIME]), meta.index.get_indexer(df[STATION])
        if min(t.min(), s.min()) < 0:
            raise ValueError("Unknown grid key")
        grid[t, s] = df.entries
        del df
    meta["missing"] = np.isnan(grid).sum(axis=0)
    meta["peak"] = np.nanmax(grid, axis=0)
    runs = []
    for j, sid in enumerate(meta.index):
        for a, b in gaps(grid[:, j]):
            if b-a+1 >= 24:
                runs.append((sid, hours[a], hours[b], b-a+1))
    rows = []
    for scope, stations in [("all", np.ones(len(meta), bool)), ("subway", meta["mode"] == "subway")]:
        for year in sorted(set(hours.year)):
            times = hours[hours.year == year]
            values = grid[hours.year == year][:, np.asarray(stations)]
            for band, subset in [("all", values), ("00-05", values[times.hour < 6]),
                                 ("06-23", values[times.hour >= 6])]:
                missing = np.isnan(subset)
                rows.append(dict(scope=scope, year=year, band=band, eligible=subset.size,
                                 missing=missing.sum(), zeros=(subset == 0).sum(),
                                 complete_hours=(~missing.any(axis=1)).sum(),
                                 hours=len(subset), entries=int(np.nansum(subset, dtype=float)),
                                 p99=np.nanpercentile(subset, 99), peak=np.nanmax(subset)))
    OUT.mkdir(exist_ok=True, parents=True)
    meta.to_csv(OUT/"stations.csv")
    pd.DataFrame(rows).to_csv(OUT/"coverage.csv", index=False)
    pd.DataFrame(runs, columns=["id","first","last","slots"]).sort_values(
        ["slots","id"], ascending=[False,True]).to_csv(OUT/"gaps.csv", index=False)
    print(meta["mode"].value_counts(), meta[["map_ok","shared_point"]].sum())


if __name__ == "__main__":
    audit()
