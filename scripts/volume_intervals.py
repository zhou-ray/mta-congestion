"""Calibrate and replay integer prediction intervals around the locked R6 model."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path

import numpy as np
import pandas as pd
from xgboost import XGBRegressor

from scripts.fit_volume import predict
from scripts.volume import CACHE, IDS, META, OUT, START, batch, issues, load

HERE = Path("results/intervals")
EDGES = [0,10,25,50,100,200,400,800,1600,3200,6400]
DAYS = ["weekday", "weekend", "holiday"]
MINIMUM = 1000


def radius(errors):
    n = len(errors)
    rank = (9*(n+1)+9)//10
    if rank > n or not np.isfinite(errors).all() or np.min(errors) < 0:
        raise ValueError("Insufficient or invalid calibration errors")
    return float(np.partition(errors, rank-1)[rank-1])


def groups(pred, weekend, holiday):
    if not np.isfinite(pred).all() or (pred < 0).any():
        raise ValueError("Invalid predicted volume")
    band = np.searchsorted(EDGES, pred, side="right")-1
    return band, np.where(holiday, 2, np.where(weekend, 1, 0))


def calibrate(errors, bands, days):
    pooled = radius(errors)
    cells = []
    for b, edge in enumerate(EDGES):
        subset = bands == b
        band_errors = errors[subset]
        enough = len(band_errors) >= MINIMUM
        fallback = radius(band_errors) if enough else pooled
        for d, label in enumerate(DAYS):
            sample = errors[subset & (days == d)]
            direct = len(sample) >= MINIMUM
            cells.append(dict(lower=edge, day=label, rows=len(sample),
                              source="cell" if direct else ("band" if enough else "pool"),
                              radius=radius(sample) if direct else fallback))
    return dict(pooled=pooled, rows=len(errors), cells=cells)


def bounds(pred, weekend, holiday, table):
    """Target-free interface for subsequent forecast generation."""
    b, d = groups(pred, weekend, holiday)
    widths = np.array([row["radius"] for row in table["cells"]]).reshape(len(EDGES), len(DAYS))
    r = widths[b,d]
    return np.maximum(0, np.floor(pred-r)), np.ceil(pred+r)


def measures(y, lo, hi):
    below, above = y < lo, y > hi
    width = hi-lo
    penalty = np.maximum(0, np.maximum(lo-y, y-hi))
    return (~(below | above), below, above, width, width+20*penalty)


def replay(entries, stage, delay, model):
    for dates in issues(stage):
        x, actual, mask, _ = batch(entries, dates, delay)
        pred = predict("R6", x, {"R6":model}).astype(float)
        valid = np.isfinite(actual[mask])
        d, s, _ = np.where(mask & np.isfinite(actual))
        yield (dates, d, s, actual[mask][valid].astype(float), pred[valid],
               x.weekend.to_numpy()[valid], x.holiday.to_numpy()[valid])


def fit(model, digest):
    parts = []
    for _, _, _, y, p, weekend, holiday in replay(load(2025), "calibrate", 14, model):
        parts.append((abs(y-p), *groups(p, weekend, holiday)))
    table = calibrate(*(np.concatenate(v) for v in zip(*parts)))
    table["model_sha256"] = digest
    (HERE/"calibration.json").write_text(json.dumps(table, indent=2)+"\n")
    print(table["rows"], table["pooled"])


def bootstrap(weeks):
    a = np.array(list(weeks.values()))
    samples = np.random.default_rng(42).integers(len(a), size=(5000, len(a)))
    n, hit, delta = a[samples].sum(axis=1).T
    return {key: np.quantile(v/n,[.025,.975]).tolist()
            for key, v in [("coverage",hit), ("score_delta",delta)]}


def evaluate(model, digest):
    table = json.loads((HERE/"calibration.json").read_text())
    if digest != table["model_sha256"]:
        raise ValueError("R6 model changed since calibration")
    entries = load(2026)
    tiers = np.asarray(pd.qcut(np.nanmean(entries[:365], axis=(0,2), dtype=float), 4, labels=False))+1
    borough = META.loc[IDS,"borough"].astype("category").cat
    labels = dict(day=DAYS, band=EDGES, borough=borough.categories,
                  lead=["01-07","08-30","31-60","61-90"])
    totals = defaultdict(lambda: np.zeros(6))
    weeks = defaultdict(lambda: np.zeros(3))
    scores = pd.read_csv(OUT/"scores.csv").query("stage=='test' and model=='R6'").set_index("delay")
    for delay in (14,7,21):
        count, absolute = 0, 0.
        for dates, d, s, y, p, weekend, holiday in replay(entries, "test", delay, model):
            band, day = groups(p, weekend, holiday)
            count += len(y)
            absolute += abs(p-y).sum()
            axes = dict(all=np.zeros(len(y), dtype=int), day=day, band=band, tier=tiers[s],
                        borough=borough.codes.to_numpy()[s], lead=np.searchsorted([7,30,60,90], d+1))
            r = table["pooled"]
            pool = measures(y, np.maximum(0,np.floor(p-r)), np.ceil(p+r))
            conditional = measures(y, *bounds(p, weekend, holiday, table))
            for method, stats in [("pooled",pool), ("conditional",conditional)]:
                for axis, codes in axes.items():
                    sums = np.stack([np.bincount(codes, weights=v) for v in (None,*stats)], axis=1)
                    for i, row in enumerate(sums):
                        if row[0]:
                            value = labels[axis][i] if axis in labels else i
                            totals[delay,method,axis,value] += row
            if delay == 14:
                daily = np.stack([np.bincount(d, weights=v, minlength=len(dates)) for v in
                                  (None, conditional[0], conditional[-1]-pool[-1])], axis=1)
                for week, row in zip(((dates-START).days-1)//7, daily):
                    weeks[week] += row
        if count != scores.loc[delay,"rows"] or not np.isclose(absolute/count, scores.loc[delay,"mae"], atol=1e-7, rtol=0):
            raise ValueError("R6 replay differs from Sprint 13")
        print("Verified",delay,count,flush=True)
    rows = []
    for key, v in totals.items():
        rows.append([*key,int(v[0]),*(v[1:]/v[0])])
    frame = pd.DataFrame(rows,columns="delay method axis value rows coverage below above width score".split())
    frame.to_csv(HERE/"scores.csv",index=False,float_format="%.10g")
    overall = frame.query("axis=='all'")
    sub = frame.query("delay==14 and method=='conditional' and axis in ['day','tier','lead']")
    ci = bootstrap(weeks)
    checks = dict(coverage=overall.query("method=='conditional'").coverage.between(.88,.92).all(),
                  score=ci["score_delta"][1] < 0, segments=sub.coverage.min() >= .85)
    result = dict(weeks=len(weeks), intervals=ci, checks=checks, trial=all(checks.values()))
    (HERE/"decision.json").write_text(json.dumps(result, default=bool, indent=2)+"\n")
    print(overall.to_string(index=False))
    print(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["fit","evaluate"])
    path = CACHE/"R6.ubj"
    model = XGBRegressor(n_jobs=4)
    model.load_model(path)
    digest = sha256(path.read_bytes()).hexdigest()
    if parser.parse_args().action == "fit":
        fit(model, digest)
    else:
        evaluate(model, digest)
