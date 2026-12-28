"""Run baseline selection first, then fit and lock the regression challengers."""
import argparse
import json
import subprocess

import numpy as np
import pandas as pd
from xgboost import XGBRegressor

from scripts.volume import CACHE, OUT, PARAMS, batch, issues, load, select

BASE = ("R1", "R0", "R2", "R3")
ML = ("R5", "R6")


def predict(name, x, models):
    if name in BASE:
        return x[name].to_numpy()
    y = models[name].predict(x)
    if name == "R6":
        y = y + x.R1.to_numpy()
    return np.maximum(0, y)


def train(entries):
    rng = np.random.default_rng(42)
    pieces, labels = [], []
    for days in issues("fit"):
        x, actual, mask, _ = batch(entries, days, 14, rng)
        pieces.append(x)
        labels.append(actual[mask])
    x, y = pd.concat(pieces, ignore_index=True), np.concatenate(labels)
    del pieces, labels
    models = {}
    for name in ML:
        model = XGBRegressor(**PARAMS)
        model.fit(x, y if name == "R5" else y-x.R1.to_numpy())
        model.save_model(CACHE/f"{name}.ubj")
        models[name] = model
        print(name, len(y), flush=True)
    return models, len(y)


def lock(family):
    entries = load(2025)
    if family == "ml" and not (OUT/"baseline.json").exists():
        raise ValueError("Select seasonal baseline first")
    models, fitted = train(entries) if family == "ml" else ({}, 0)
    order = ML if models else BASE
    errors = dict.fromkeys(order, 0.)
    count = 0
    for days in issues("select"):
        x, actual, mask, _ = batch(entries, days, 14)
        y = actual[mask].astype(float)
        valid = np.isfinite(y)
        count += int(valid.sum())
        for name in order:
            pred = predict(name, x, models)
            if not np.isfinite(pred).all() or (pred < 0).any():
                raise ValueError("Invalid prediction")
            errors[name] += float(abs(pred[valid]-y[valid]).sum())
    scores = {k: v/count for k,v in errors.items()}
    result = dict(revision=subprocess.check_output(["git","rev-parse","HEAD"], text=True).strip(),
                  fit_rows=fitted, rows=count, mae=scores, selected=select(scores, order))
    (OUT/f"{family}.json").write_text(json.dumps(result, indent=2)+"\n")
    print(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("family", choices=["baseline","ml"])
    lock(parser.parse_args().family)
