"""Verify each monthly feature batch without fitting or replacing a classifier."""
import pandas as pd

from src.dataset import EVALUATION, TRAIN, VALIDATION, batches
from src.features import STATION, TIME, ZONE
from src.model import FEATURE_COLS
from src.station_features import fit_station_features


def check(period, stations, thresholds):
    count = 0
    previous = None
    for df in batches(period, stations, thresholds):
        origin = df[TIME].dt.tz_localize(ZONE)
        target = df.target_timestamp.dt.tz_localize(ZONE)
        if not (target - origin).eq(pd.Timedelta(hours=2)).all():
            raise ValueError("Invalid forecast horizon")
        if df[TIME].min() < pd.Timestamp(period[0]) or (
            period[1] and df.target_timestamp.max() >= pd.Timestamp(period[1])
        ):
            raise ValueError("Observation outside split")
        if previous is not None and df[TIME].min() <= previous:
            raise ValueError("Overlapping batches")
        previous = df[TIME].max()
        if df.duplicated([STATION, TIME]).any() or df[FEATURE_COLS].isna().any().any():
            raise ValueError(f"Invalid features in batch ending {previous}")
        count += len(df)
    if not count:
        raise ValueError(f"No observations for {period}")
    print(f"{period[0]} through {previous}  {count:,} origins", flush=True)


if __name__ == "__main__":
    stations, thresholds = fit_station_features()
    for period in TRAIN, VALIDATION, EVALUATION:
        check(period, stations, thresholds)
