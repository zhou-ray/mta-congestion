"""Observed local entries, independent of high-demand classification."""
import numpy as np
import pandas as pd

from src.features import STATION, TIME, ZONE
from src.query import get_hourly_ridership


def hourly(start, end, root=None):
    df = get_hourly_ridership(start=start, end=end, root=root).rename(columns={"ridership": "entries"})
    valid = df[TIME].dt.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()
    return df.loc[valid].copy()


def grid(frame, ids, start, end):
    """Half-open day range. Missing and clock-change slots remain NaN."""
    out = np.full(((end-start).days, len(ids), 24), np.nan, dtype="float32")
    station = pd.Index(ids).get_indexer(frame[STATION])
    day = (frame[TIME]-start).dt.days
    if (station < 0).any() or (day < 0).any() or (day >= len(out)).any():
        raise ValueError("Unexpected station or day")
    out[day, station, frame[TIME].dt.hour] = frame.entries
    return out
