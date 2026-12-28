"""Issue-at-a-time scoring on common support, including missing-label diagnostics."""
from collections import defaultdict
import json

import numpy as np
import pandas as pd
from xgboost import XGBRegressor

from scripts.fit_volume import BASE, ML, predict
from scripts.volume import CACHE, IDS, META, OUT, START, batch, issues, load


def top(values):
    # Input station axis is already sorted by string ID.
    return np.argsort(-values, axis=1, kind="stable")[:, :10]


def interval(weeks):
    values = np.asarray(weeks)
    draws = np.random.default_rng(42).integers(len(values), size=(5000, len(values)))
    n, diff = values[draws].sum(axis=1).T
    return np.quantile(diff/n, [.025, .975])


def metrics(values):
    n, total, absolute, squared, signed = values
    return dict(rows=int(n), mae=absolute/n, rmse=np.sqrt(squared/n), bias=signed/n,
                wape=absolute/total if total else None, volume_bias=signed/total if total else None)


def grouped(groups, key, labels, error, y):
    codes, names = pd.factorize(labels)
    sums = np.stack([np.bincount(codes, weights=v) for v in
                     (None, y, abs(error), error**2, error)], axis=1)
    for name, row in zip(names, sums):
        groups[(*key, name)] += row


def evaluate(entries, stage, delay, models, pair):
    groups = defaultdict(lambda: np.zeros(5))
    station = defaultdict(lambda: np.zeros((2, len(IDS))))
    weeks = defaultdict(lambda: np.zeros(2))
    hits = defaultdict(int)
    distinct = np.zeros(entries.shape, bool)
    tiers = np.asarray(pd.qcut(np.nanmean(entries[:365], axis=(0,2), dtype=float), 4, labels=False))+1
    borough = META.loc[IDS,"borough"].astype("category").cat
    eligible = observed = supported = complete = 0
    for days in issues(stage):
        x, actual, mask, slots = batch(entries, days, delay)
        eligible += slots
        observed += np.isfinite(actual).sum()
        supported += mask.sum()
        good = mask & np.isfinite(actual)
        first = (days[0]-START).days
        distinct[first:first+len(days)] |= good
        d, s, h = np.where(good)
        y = actual[good].astype(float)
        keep = np.isfinite(actual[mask])
        full = good.all(axis=1)
        complete += full.sum()
        target = top(actual.transpose(0,2,1)[full])
        week = ((days-START).days-1)//7
        # START is Sunday, so Monday January 2 is the first week boundary.
        segments = dict(lead=np.searchsorted([7,30,60,90], d+1),
                        borough=borough.codes.to_numpy()[s], tier=tiers[s], hour=h,
                        weekend=x.weekend.to_numpy()[keep], holiday=x.holiday.to_numpy()[keep],
                        active=x.active.to_numpy()[keep],
                        peak=(days.weekday.to_numpy()[d]<5) & np.isin(h,[7,8,9,16,17,18]),
                        age=np.searchsorted([6,13,27], x.age.to_numpy()[keep]))
        for name in BASE+ML:
            prediction = predict(name, x, models)
            if len(prediction) != len(x) or not np.isfinite(prediction).all() or (prediction<0).any():
                raise ValueError("Invalid forecast or unequal support")
            grid = np.full(actual.shape, np.nan)
            grid[mask] = prediction
            ranked = top(grid.transpose(0,2,1)[full])
            hits[name] += (ranked[:,:,None] == target[:,None,:]).any(axis=2).sum()
            error = prediction[keep]-y
            station[name][0] += np.bincount(s, minlength=len(IDS))
            station[name][1] += np.bincount(s, weights=abs(error), minlength=len(IDS))
            for axis, labels in segments.items():
                grouped(groups, (name, axis), labels, error, y)
            if name in pair:
                counts = np.bincount(d, minlength=len(days))
                losses = np.bincount(d, weights=abs(error), minlength=len(days))
                for w, n, loss in zip(week, counts, losses):
                    weeks[w] += (n, loss) if name == pair[1] else (0, -loss)
    mapping = dict(lead=["01-07","08-30","31-60","61-90"], borough=borough.categories,
                   age=["00-06","07-13","14-27","28+"])
    rows, slices = [], []
    for (name, axis, label), values in groups.items():
        value = mapping[axis][int(label)] if axis in mapping else int(label)
        slices.append(dict(stage=stage, delay=delay, model=name, axis=axis, value=value, **metrics(values)))
    for name, (counts, losses) in station.items():
        total = sum(v for (model, axis, _), v in groups.items() if model == name and axis == "hour")
        stats = metrics(total)
        rows.append(dict(stage=stage, delay=delay, model=name, **stats,
                         macro=np.mean(losses[counts>0]/counts[counts>0]), stations=(counts>0).sum(),
                         complete=complete, recall=hits[name]/(10*complete) if complete else None,
                         distinct=distinct.sum(), eligible=eligible, supported=supported,
                         observed=observed, unsupported=eligible-supported,
                         missing_supported=supported-stats["rows"], coverage=supported/eligible,
                         observed_coverage=stats["rows"]/observed))
    low, high = interval(list(weeks.values()))
    n, delta = sum(weeks.values())
    return rows, slices, dict(stage=stage, delay=delay, baseline=pair[0], challenger=pair[1],
                              weeks=len(weeks), delta=delta/n, low=low, high=high)


def run():
    pair = [json.loads((OUT/f"{k}.json").read_text())["selected"] for k in ("baseline","ml")]
    models = {}
    for name in ML:
        models[name] = XGBRegressor(n_jobs=4)
        models[name].load_model(CACHE/f"{name}.ubj")
    entries = load(2026)
    scores, segments, paired = [], [], []
    for stage, delay in [("select",14), ("test",14), ("test",7), ("test",21)]:
        rows, slices, comparison = evaluate(entries, stage, delay, models, pair)
        if stage == "select":
            for family in ("baseline","ml"):
                locked = json.loads((OUT/f"{family}.json").read_text())
                for row in rows:
                    if row["model"] in locked["mae"]:
                        np.testing.assert_allclose(row["mae"], locked["mae"][row["model"]])
        print(comparison, flush=True)
        scores.extend(rows)
        segments.extend(slices)
        paired.append(comparison)
    for key, data in [("scores",scores), ("segments",segments), ("paired",paired)]:
        pd.DataFrame(data).to_csv(OUT/f"{key}.csv", index=False, float_format="%.10g")


if __name__ == "__main__":
    run()
