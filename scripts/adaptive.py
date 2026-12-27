"""Historical planner experiments. All dates are local, inclusive calendar dates."""
import json
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd

from scripts.forecast import MIN_SAMPLES, observations
from src.features import STATION, TIME, ZONE
from src.model import load_bundle

OUT = Path("results/adaptive")
CACHE = Path("data/cache/adaptive")
HALVES = (4, 13, 26, 52)
PRIORS = ("laplace", "jeffreys", "station")
IDS = sorted(json.loads(Path("visualizations/forecast_data.json").read_text())["stations"])


def prepare(year):
    from scripts.experiment import manifest
    expected = json.loads(Path("results/retrospective/manifest.json").read_text())
    current = manifest()
    for key in ("parquet_sha256", "bundle_sha256"):
        if current[key] != expected[key]:
            raise ValueError(f"Snapshot mismatch: {key}")
    cuts = load_bundle()["thresholds"]
    CACHE.mkdir(parents=True, exist_ok=True)
    for y in range(2023, year + 1):
        end = min(pd.Timestamp(y+1, 1, 1), pd.Timestamp("2026-12-17"))
        start = pd.Timestamp(y, 1, 1)
        df = observations(start.date(), end.date(), cuts)
        data = np.full(((end-start).days, len(IDS), 24), np.nan, dtype="float32")
        data[(df[TIME]-start).dt.days, pd.Index(IDS).get_indexer(df[STATION]), df[TIME].dt.hour] = df.entries
        np.save(CACHE / f"{y}.npy", data)
        print(y, len(df), flush=True)


def grid():
    yield "M0", 0, 0, "none"
    for prior in PRIORS:
        yield "M1", 0, 0, prior
    yield "M2", 52, 0, "none"
    yield "M3", 26, 0, "none"
    for half in HALVES:
        yield "M4", 52, half, "none"
    for prior in PRIORS:
        yield "M5", 52, 0, prior
    for half in HALVES:
        for prior in PRIORS:
            yield "M6", 52, half, prior


def counts(history, weekday, half):
    """Input ends on weekday. Align the most recent observation for each weekly slot."""
    n = np.zeros((7, *history.shape[1:]), dtype=np.int16)
    hits = np.zeros_like(n, dtype=float)
    for d in range(7):
        stack = history[::-1][(weekday-d) % 7::7]
        n[d] = np.isfinite(stack).sum(axis=0)
        if half:
            w = np.exp2(-np.arange(len(stack))/half)[:, None, None]
            mass = (np.isfinite(stack)*w).sum(axis=0)
            hits[d] = np.nansum(stack*w, axis=0)*n[d]/np.maximum(mass, 1e-12)
        else:
            hits[d] = np.nansum(stack, axis=0)
    return hits, n, np.nanmean(history, axis=(0, 2))[:, None]


def rates(stats, prior):
    hits, n, station = stats
    a, b = {"none": (0, 0), "jeffreys": (.5, 1), "laplace": (1, 2),
            "station": (2*station, 2)}[prior]
    return np.where(n >= MIN_SAMPLES, (hits+a)/np.maximum(n+b, 1), np.nan)


def window(issue, delay, weeks):
    if not weeks:
        return pd.Timestamp(issue.year-1, 1, 1), pd.Timestamp(issue.year-1, 12, 31)
    last = issue - pd.Timedelta(days=delay)
    return last - pd.Timedelta(days=7*weeks-1), last


class Replay:
    def __init__(self, year):
        self.year = year
        self.start = pd.Timestamp(year-1, 1, 1)
        self.end = pd.Timestamp("2026-12-16" if year == 2026 else "2025-12-31")
        previous = np.load(CACHE / f"{year-1}.npy")
        self.entries = np.concatenate([previous, np.load(CACHE / f"{year}.npy")])
        bundle = load_bundle()
        cuts = np.array([bundle["thresholds"][s] for s in IDS])[:, None]
        self.high = np.where(np.isfinite(self.entries), self.entries >= cuts, np.nan).astype("float32")
        self.tier = bundle["stations"].set_index(STATION).loc[IDS].station_tier.to_numpy()
        old = np.load(CACHE / f"{year-2}.npy")
        delta = abs(np.nanmean(previous, axis=(0, 2))-np.nanmean(old, axis=(0, 2)))
        self.changed = delta >= np.quantile(delta, .75)

    def issues(self, configs, delay=14):
        fixed = {}
        for issue in pd.date_range(pd.Timestamp(self.year, 2, 1), self.end, freq="30D"):
            days = pd.date_range(issue, min(issue+pd.Timedelta(days=89), self.end))
            i = (issue-self.start).days
            times = pd.date_range(issue, periods=24*len(days), freq="h")
            skip = times.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").isna().reshape(-1, 24)
            rolling = {}
            tables, costs = [], []
            for _, weeks, half, prior in configs:
                start, end = window(issue, delay, weeks)
                if end > issue-pd.Timedelta(days=delay) or start < self.start:
                    raise ValueError("Invalid publication window")
                cached = rolling if weeks else fixed
                key = weeks, half
                tick = perf_counter()
                if key not in cached:
                    history = self.high[(start-self.start).days:(end-self.start).days+1]
                    cached[key] = counts(history, end.weekday(), half)
                tables.append(rates(cached[key], prior))
                costs.append(perf_counter()-tick)
            yield days, self.entries[i:i+len(days)], self.high[i:i+len(days)], skip, tables, costs


def select():
    replay = Replay(2025)
    configs = list(grid())
    totals = np.zeros((len(configs), 3))
    matched = 0
    for days, _, y, _, tables, _ in replay.issues(configs):
        common = np.isfinite(np.stack(tables)).all(axis=0)
        for day in range(7):
            truth = y[days.weekday == day]
            n = np.isfinite(truth).sum(axis=0)
            hits = np.nansum(truth, axis=0)
            for j, table in enumerate(tables):
                p = table[day]
                loss = hits*(1-p)**2 + (n-hits)*p**2
                totals[j] += n[np.isfinite(p)].sum(), n.sum(), loss[common[day]].sum()
            matched += n[common[day]].sum()
    result = pd.DataFrame(configs, columns=["family", "weeks", "half", "prior"])
    result["coverage"] = totals[:, 0]/totals[:, 1]
    result["matched"] = matched
    result["brier"] = totals[:, 2]/matched
    result["eligible"] = result.coverage >= result.coverage.iloc[0]-.005
    result["selected"] = result.index.isin(result.groupby("family").brier.idxmin())
    result.to_csv(OUT / "selection.csv", index=False)
    print(result[result.selected].to_string(index=False))


if __name__ == "__main__":
    prepare(2025)
    select()
