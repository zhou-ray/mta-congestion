"""Build the planner's historical frequencies from observed station-hours."""
import argparse
import json
from datetime import date
from pathlib import Path

import pandas as pd

from src.config import PROJECT_ROOT
from src.features import STATION, TIME, ZONE
from src.query import get_connection
from src.station_features import fit_station_features

MIN_SAMPLES = 20


def observations(start, end, cutoffs, *, root=None):
    """Observed, unambiguous local hours only. End date is exclusive."""
    with get_connection(root) as db:
        frame = db.execute("""
            SELECT station_complex_id, transit_timestamp, sum(ridership) AS entries
            FROM ridership WHERE transit_timestamp >= ? AND transit_timestamp < ?
            GROUP BY ALL
        """, [start, end]).df()
    valid = frame[TIME].dt.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()
    frame = frame.loc[valid].copy()
    threshold = frame[STATION].map(cutoffs)
    if threshold.isna().any():
        raise ValueError("Station without a 2023 cutoff")
    frame["high"] = frame.entries >= threshold
    frame["slot"] = frame[TIME].dt.weekday * 24 + frame[TIME].dt.hour
    return frame


def profile(year, cutoffs, **options):
    start, end = date(year, 1, 1), date(year+1, 1, 1)
    return period_counts(start, end, cutoffs, **options)


def period_counts(start, end, cutoffs, **options):
    df = observations(start, end, cutoffs, **options)
    if df[TIME].dt.normalize().nunique() != (end-start).days:
        raise ValueError("Reference year is missing dates")
    counts = df.groupby([STATION, "slot"]).high.agg(["sum", "size"])
    return counts.reindex(pd.MultiIndex.from_product(
        [sorted(cutoffs), range(168)], names=[STATION, "slot"]), fill_value=0)


def build(year, *, root=None, cutoffs=None):
    if cutoffs is None:
        _, cutoffs = fit_station_features()
    return dict(year=year, **build_period(date(year, 1, 1), date(year+1, 1, 1), cutoffs, root))


def build_period(start, end, cutoffs, root):
    """Aggregate a half-open local date range and use labels from that same period."""
    counts = period_counts(start, end, cutoffs, root=root)
    with get_connection(root) as db:
        labels = db.execute("""
            SELECT station_complex_id, arg_max(station_complex, transit_timestamp),
                   arg_max(borough, transit_timestamp)
            FROM ridership WHERE transit_timestamp >= ? AND transit_timestamp < ?
            GROUP BY station_complex_id
        """, [start, end]).fetchall()
    stations = {sid: dict(name=name, borough=borough, threshold=cutoffs[sid],
                          slots=counts.loc[sid].values.tolist()) for sid, name, borough in labels}
    if stations.keys() != cutoffs.keys():
        raise ValueError("Station coverage differs from cutoff year")
    return dict(minimum=MIN_SAMPLES, stations=stations)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2025)
    data = build(parser.parse_args().year)
    path = Path(PROJECT_ROOT) / "visualizations/forecast_data.json"
    path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False))
    print(f"Built {len(data['stations'])} station profiles for {data['year']}")
