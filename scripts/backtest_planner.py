"""Four consecutive 90-day windows from a frozen 2024 weekday/hour profile."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score

from scripts.forecast import MIN_SAMPLES, observations, profile
from src.config import PROJECT_ROOT
from src.features import STATION, TIME, ZONE
from src.station_features import fit_station_features

START = pd.Timestamp("2025-02-01")
END = START + pd.Timedelta(days=360)


def recommend(rates):
    """Choose the lowest rate in a same-day ±2h window, preferring closer then earlier."""
    hours = np.arange(24)
    best = np.broadcast_to(hours, rates.shape).copy()
    low = rates.copy()
    for offset in [-1, 1, -2, 2]:
        alternative = np.roll(rates, -offset, axis=1)
        eligible = (hours + offset >= 0) & (hours + offset < 24)
        better = eligible & (alternative < low)
        low[better] = alternative[better]
        best = np.where(better, hours + offset, best)
    return best


def summarize(actual, probability):
    return dict(rows=len(actual), roc_auc=roc_auc_score(actual, probability),
                brier=float(np.mean((actual-probability)**2)),
                mean_score=float(probability.mean()), prevalence=float(actual.mean()))


def evaluate(legacy=None):
    _, cutoffs = fit_station_features()
    counts = profile(2024, cutoffs)
    rates = (counts["sum"] / counts["size"]).where(counts["size"] >= MIN_SAMPLES)
    table = rates.to_numpy().reshape(-1, 168)
    truth = observations(START, END, cutoffs)
    ids = sorted(cutoffs)
    slots = pd.date_range(START, END, freq="h", inclusive="left")
    entries = truth.pivot(index=STATION, columns=TIME, values="entries").reindex(
        index=ids, columns=slots).to_numpy()
    high = (entries >= np.array([cutoffs[k] for k in ids])[:, None]).astype(float)
    p = table[:, slots.weekday * 24 + slots.hour]
    unique = slots.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()
    p[:, ~unique] = np.nan
    valid = np.isfinite(entries) & np.isfinite(p)
    result = {"first_day": str(START.date()), "last_day": str(slots[-1].date()),
              "observed": int(np.isfinite(entries).sum()), "profile": summarize(high[valid], p[valid])}
    if legacy is not None:
        old = legacy.loc[slots, ids].to_numpy().T
        result["legacy_display_hour"] = summarize(high[valid], old[valid])
        # Diagnostic only. Compare the original scores at t with demand at t+2.
        utc = slots.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").tz_convert("UTC")
        earlier = (utc - pd.Timedelta(hours=2)).tz_convert(ZONE).tz_localize(None)
        aligned = legacy.reindex(earlier, columns=ids).to_numpy(copy=True).T
        aligned[:, ~earlier.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").notna()] = np.nan
        paired = valid & np.isfinite(aligned)
        result["legacy_realigned"] = summarize(high[paired], aligned[paired])
    lead = np.arange(len(slots)) // 24 % 90
    for start, stop in [(0, 7), (7, 30), (30, 90)]:
        mask = valid & (lead >= start) & (lead < stop)
        result[f"day_{start+1}_{stop}"] = summarize(high[mask], p[mask])

    # Candidate choice sees only profile rates. Check realized demand afterwards.
    choices = recommend(p.reshape(-1, 24))
    selected = np.take_along_axis(entries.reshape(-1, 24), choices, axis=1).reshape(p.shape)
    changed = valid & (choices.reshape(p.shape) != slots.hour.to_numpy())
    paired = changed & np.isfinite(selected)
    result["suggestions"] = dict(changed=int(changed.sum()), paired=int(paired.sum()),
        fewer_entries=int((selected[paired] < entries[paired]).sum()),
        equal_entries=int((selected[paired] == entries[paired]).sum()))
    return result


def check_published_profile():
    """Validate the serialized 2025 reference directly on later local observations."""
    path = Path(PROJECT_ROOT) / "visualizations/forecast_data.json"
    data = json.loads(path.read_text())
    if data["year"] != 2025:
        raise ValueError("This replay requires the 2025 reference artifact")
    stations = data["stations"]
    actual = observations("2026-02-01", "2026-12-17",
                          {s: row["threshold"] for s, row in stations.items()})
    actual = actual.sort_values([STATION, TIME])
    ids = sorted(stations)
    counts = np.array([stations[s]["slots"] for s in ids])
    hits, n = counts[pd.Index(ids).get_indexer(actual[STATION]), actual.slot].T
    valid = n >= data["minimum"]
    return summarize(actual.high.to_numpy()[valid], hits[valid] / n[valid])


if __name__ == "__main__":
    output = Path(PROJECT_ROOT) / "results/planner"
    output.mkdir(parents=True, exist_ok=True)
    result = evaluate()
    result["profile_2025_feb_dec_2026"] = check_published_profile()
    (output / "backtest.json").write_text(json.dumps(result, indent=2) + "\n")
