"""Sprint 11A. Build one issue at a time with a strict publication cutoff."""
from datetime import timedelta
from functools import lru_cache
from pathlib import Path

import holidays
import numpy as np
import pandas as pd

from scripts.adaptive import CACHE, IDS, counts, rates, window
from src.features import STATION, ZONE
from src.model import load_bundle

OUT = Path("results/operational")
WORK = CACHE.parent / "operational"
START = pd.Timestamp("2023-01-01")
PERIODS = {"fit": ("2024-02-01", "2024-12-31"),
           "select": ("2025-02-01", "2025-06-30"),
           "calibrate": ("2025-07-31", "2025-12-31"),
           "test": ("2026-02-01", "2026-12-16")}


@lru_cache
def calendar(year):
    return holidays.US(subdiv="NY", years=[year-1, year, year+1])


def holiday_flags(days):
    return np.array([d.date() in calendar(d.year) for d in days])


def issues(stage):
    start, end = map(pd.Timestamp, PERIODS[stage])
    for issue in pd.date_range(start, end, freq="30D"):
        yield pd.date_range(issue, min(end, issue + pd.Timedelta(days=89)))


def mean(x, default=0):
    n = np.isfinite(x).sum(axis=0)
    return np.where(n, np.nansum(x, axis=0)/np.maximum(n, 1), default)


def logit(p):
    p = np.clip(p, .005, .995)
    return np.log(p/(1-p))


def weekend_rule(base, weekend, weekday, holiday):
    return np.where(holiday & (weekday < 5) & np.isfinite(weekend), weekend, base)


def weekly(history, cuts, end):
    """Only consume history through end. Align 52 weeks to Monday-first slots."""
    first = end - pd.Timedelta(days=363)
    x = history[-364:]
    valid = np.isfinite(x)
    high = np.where(valid, x >= cuts, np.nan)
    hits, n, _ = counts(high, end.weekday(), 0)
    base = rates((hits,n,0), "none")
    order = (np.arange(7)-first.weekday()) % 7

    def weeks(values):
        return values.reshape(52,7,*values.shape[1:])[:,order]

    busy, entries = weeks(high), weeks(x)
    typical = mean(entries)
    recent = mean(entries[-4:], typical)
    prior = history[-392:-364]
    older = recent
    if len(prior) == 28:
        older = mean(prior.reshape(4,7,*x.shape[1:])[:,order], recent)
    holiday_rows = holiday_flags(pd.date_range(first, end))
    historic_holiday = mean(high[holiday_rows], 0)
    weekend = (base[5]+base[6])/2
    scale = np.maximum(cuts,1)
    values = dict(p52=base, support=n, baseline_logit=logit(base),
                  typical=typical/scale, recent=recent/scale, trend=(recent-typical)/scale,
                  yoy=(recent-older)/scale)
    for k in (4,13,26):
        values[f"p{k}"] = mean(busy[-k:],base)
    return values, weekend, historic_holiday


class Data:
    start = START

    def __init__(self, through=None):
        if through is not None:
            self.entries = np.concatenate([np.load(CACHE/f"{y}.npy") for y in range(2023, through+1)])
        b = load_bundle()
        self.cuts = np.array([b["thresholds"][sid] for sid in IDS])[:,None]
        self.stations = b["stations"].set_index(STATION).loc[IDS]

    def batch(self, days, delay, rng=None):
        i = (days[0]-self.start).days
        actual = self.entries[i:i+len(days)]
        sample = None
        if rng is not None:
            sample = np.isfinite(actual) & (rng.random(actual.shape)<.25)
        return (*self.features(days, delay, sample), actual, actual>=self.cuts)

    def features(self, days, delay, sample=None):
        """Construct supported forecasts without reading target entries."""
        _, end = window(days[0], delay, 52)
        if delay < 1 or not 364 <= (end-self.start).days+1 <= len(self.entries):
            raise ValueError("Requested history unavailable")
        features, weekend, past = weekly(self.entries[:(end-self.start).days+1], self.cuts, end)
        weekday = days.weekday.to_numpy()
        holiday = holiday_flags(days)
        times = pd.date_range(days[0], periods=24*len(days), freq="h")
        skip = times.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").isna().reshape(-1,1,24)
        supported = np.isfinite(features["p52"][weekday]) & ~skip
        if sample is not None:
            supported &= sample
        d,s,h = np.where(supported)
        w = weekday[d]
        x = {name: a[w,s,h] for name,a in features.items()}
        base = x["p52"]
        weekends = weekend[s,h]
        sun = np.where(np.isfinite(weekends), weekends, base)
        month = days.month.to_numpy()[d]
        x.update(weekend_rate=sun, holiday_rate=past[s,h], hour=h, weekday=w,
                 weekend=w>=5, month=month, holiday=holiday[d],
                 before=holiday_flags(days+timedelta(days=1))[d],
                 after=holiday_flags(days-timedelta(days=1))[d], horizon=d+1,
                 holiday_delta=holiday[d]*(sun-base),
                 hour_sin=np.sin(2*np.pi*h/24), hour_cos=np.cos(2*np.pi*h/24),
                 month_sin=np.sin(2*np.pi*month/12),
                 month_cos=np.cos(2*np.pi*month/12))
        for key in ["station_tier","num_lines","is_terminal","avg_ridership"]:
            x[key] = self.stations[key].to_numpy()[s]
        matrix = pd.DataFrame(x, dtype="float32")
        if not np.isfinite(matrix.to_numpy()).all():
            raise ValueError("Nonfinite operational feature")
        rule = weekend_rule(base, weekends, w, holiday[d])
        return matrix, base, rule, supported
