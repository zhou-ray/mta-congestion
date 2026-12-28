"""Subway-only station-hour volume features. The cutoff is inclusive."""
import json
from pathlib import Path

import numpy as np
import pandas as pd

from scripts.operational import START, holiday_flags, issues, mean
from src.entries import grid, hourly
from src.features import ZONE

OUT = Path("results/demand")
CACHE = Path("data/cache/volume")
META = pd.read_csv(OUT/"stations.csv", dtype={"id": str}).set_index("id").sort_index()
IDS = META.index[META["mode"] == "subway"]
PARAMS = dict(objective="reg:squarederror", tree_method="hist", n_estimators=180,
              max_depth=6, learning_rate=.07, random_state=42, n_jobs=4)


def prepare():
    from scripts.experiment import digest
    from src.config import RAW_DATA_PATH
    root = Path(RAW_DATA_PATH)
    expected = json.loads(Path("results/retrospective/manifest.json").read_text())
    hashes = {p.relative_to(root).as_posix(): digest(p) for p in root.rglob("*.parquet")}
    if hashes != expected["parquet_sha256"]:
        raise ValueError("Unrecognized snapshot")
    CACHE.mkdir(exist_ok=True, parents=True)
    for year in range(2023, 2027):
        start = pd.Timestamp(year, 1, 1)
        end = min(pd.Timestamp(year+1, 1, 1), pd.Timestamp("2026-12-17"))
        frame = hourly(start.date(), end.date())
        array = grid(frame, META.index, start, end)[:, META["mode"] == "subway"]
        np.save(CACHE/f"{year}.npy", array)
        print(year, np.isfinite(array).sum(), flush=True)
        del frame


def load(through):
    coverage = pd.read_csv(OUT/"coverage.csv").query("scope == 'subway' and band == 'all'")
    arrays = []
    for year in range(2023, through+1):
        x = np.load(CACHE/f"{year}.npy")
        row = coverage.set_index("year").loc[year]
        if (x.shape[1:] != (len(IDS), 24) or np.isfinite(x).sum() != row.eligible-row.missing
                or np.nansum(x, dtype=float) != row.entries):
            raise ValueError("Grid disagrees with audited coverage")
        arrays.append(x)
    return np.concatenate(arrays)


def seasonal(history, end):
    if len(history) != 364:
        raise ValueError("Require 52 complete calendar weeks")
    order = (np.arange(7)-end.weekday()-1) % 7
    x = history.reshape(52, 7, *history.shape[1:])[:, order].astype(float)
    valid = np.isfinite(x)
    n = valid.sum(axis=0)
    lag = valid[::-1].argmax(axis=0)
    last = np.take_along_axis(x[::-1], lag[None], axis=0)[0]
    weight = np.exp2(-np.arange(51, -1, -1)/13)[:, None, None, None]*valid
    weighted = np.nansum(x*weight, axis=0)/np.maximum(weight.sum(axis=0), 1e-12)
    # Empty slots never pass support. Avoid all-NaN median warnings.
    med = np.zeros_like(last)
    med[n > 0] = np.nanmedian(x[:, n > 0], axis=0)
    age = lag*7 + ((end.weekday()-np.arange(7)) % 7)[:, None, None]
    typical = mean(x)
    return dict(R0=last, R1=typical, R2=med, R3=weighted, age=age, support=n,
                recent=mean(x[-4:], typical), quarter=mean(x[-13:], typical),
                trend=mean(x[-4:], typical)-typical, spread=np.sqrt(np.maximum(
                    mean(x*x)-typical**2, 0)))


def batch(entries, days, delay, rng=None):
    end = days[0]-pd.Timedelta(days=delay)
    stop = (end-START).days+1
    if delay < 1 or not 364 <= stop <= len(entries):
        raise ValueError("Insufficient history or invalid delay")
    history = entries[stop-364:stop]
    first = (days[0]-START).days
    actual = entries[first:first+len(days)]
    sample = None
    if rng is not None:
        sample = np.isfinite(actual) & (rng.random(actual.shape) < .25)
    x, mask, count = features(history, end, days, sample)
    return x, actual, mask, count


def features(history, end, days, sample=None):
    """Generate R6 inputs from exactly 364 observed calendar days, without labels."""
    if days[0] <= end or not days.equals(pd.date_range(days[0], periods=len(days))):
        raise ValueError("Expected consecutive dates after the cutoff")
    values = seasonal(history, end)
    times = pd.date_range(days[0], periods=24*len(days), freq="h")
    valid = times.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()
    eligible = valid.reshape(-1, 1, 24)
    supported = eligible & (values["support"][days.weekday] >= 20)
    mask = supported if sample is None else supported & sample
    d, s, h = np.where(mask)
    w = days.weekday.to_numpy()[d]
    x = {key: val[w,s,h] for key, val in values.items()}
    one = pd.Timedelta(days=1)
    x.update(hour=h, weekday=w, month=days.month.to_numpy()[d], lead=d+1,
             holiday=holiday_flags(days)[d], before=holiday_flags(days+one)[d],
             after=holiday_flags(days-one)[d], weekend=w>=5,
             sat=values["R1"][5,s,h], sun=values["R1"][6,s,h],
             active=np.isfinite(history[-7:]).any(axis=(0,2))[s])
    return pd.DataFrame(x, dtype="float32"), mask, int(valid.sum()*history.shape[1])


def select(scores, order):
    limit = min(scores[k] for k in order)*1.005
    return next(k for k in order if scores[k] <= limit)


if __name__ == "__main__":
    prepare()
