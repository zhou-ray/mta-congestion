"""One retrospective feature path for training, validation and historical scoring."""
import pandas as pd

from src.features import (TIME, add_congestion_label, add_holiday_features,
                          add_lag_features, add_time_features, drop_nulls)
from src.query import get_connection, get_hourly_ridership
from src.station_features import TRAIN, merge_station_features

VALIDATION = (TRAIN[1], "2025-01-01")
EVALUATION = (VALIDATION[1], None)


def batches(period, stations, thresholds, station_id=None):
    """Half-open period. Overlap is context only. Never look past the split end."""
    start, end = period
    start = pd.Timestamp(start)
    if end is None:
        with get_connection() as db:
            end = db.execute("SELECT max(transit_timestamp) FROM ridership").fetchone()[0]
        end = pd.Timestamp(end) + pd.Timedelta(hours=1)
    end = pd.Timestamp(end)
    while start < end:
        stop = min(start + pd.offsets.MonthBegin(), end)
        # Pad the 168h history and 2h lookahead by one hour for DST transitions.
        history = max(pd.Timestamp(TRAIN[0]), start - pd.Timedelta(hours=169))
        until = min(stop + pd.Timedelta(hours=3), end)
        raw = get_hourly_ridership(station_id=station_id, start=history, end=until)
        if not raw.empty:
            frame = add_lag_features(raw)
            frame = add_congestion_label(frame, precomputed_thresholds=thresholds)
            frame = drop_nulls(frame[frame[TIME].between(start, stop, inclusive="left")])
            if not frame.empty:
                frame = add_holiday_features(add_time_features(frame))
                yield merge_station_features(frame, stations)
        start = stop


def dataset(period, stations, thresholds, station_id=None):
    return pd.concat(batches(period, stations, thresholds, station_id), ignore_index=True)
