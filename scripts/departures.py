"""Evaluate a fixed inconvenience penalty alongside the existing ±2 hour rule."""
import joblib
import numpy as np
import pandas as pd

from scripts.adaptive_report import decisions
from scripts.operational import Data, OUT, WORK, issues
from scripts.operational_checks import grids


def choose(p, penalty=.05):
    """Charge one penalty for switching plus one per hour moved."""
    hours = np.arange(24)
    best = np.broadcast_to(hours, p.shape).copy()
    cost = p.astype(float).copy()
    for step in (-1, 1, -2, 2):
        alt = hours + step
        value = np.roll(p, -step, axis=-1) + penalty * (1 + abs(step))
        take = (alt >= 0) & (alt < 24) & (value < cost - 1e-8)
        best = np.where(take, alt, best)
        cost = np.where(take, value, cost)
    return best


def compare(entries, cuts, control, candidate):
    if not np.array_equal(np.isfinite(control), np.isfinite(candidate)):
        raise ValueError("Unequal forecast support")
    valid = np.isfinite(entries) & np.isfinite(control)
    options = {"M0": decisions(entries, control), "M5": decisions(entries, candidate)}
    for name, penalty in [("M5_guarded", .05), ("M5_light", .01), ("M5_half", .005)]:
        chosen = choose(candidate, penalty)
        options[name] = np.take_along_axis(entries, chosen, axis=-1), abs(chosen-np.arange(24))
    shared = valid.copy()
    for picked, _ in options.values():
        shared &= np.isfinite(picked)
    for name, (picked, shift) in options.items():
        p = control if name == "M0" else candidate
        moved = valid & (shift > 0)
        paired = moved & np.isfinite(picked)
        yield dict(policy=name, rows=valid.sum(), changes=moved.sum(),
                   hours=shift[moved].sum(), pairs=paired.sum(),
                   wins=(picked[paired] < entries[paired]).sum(),
                   small=(abs(picked[paired]-entries[paired]) <= 5).sum(),
                   shared=shared.sum(), total=picked[shared].sum(dtype=float),
                   squared=((p[valid]-(entries >= cuts)[valid])**2).sum(dtype=float))


def report(rows):
    df = pd.DataFrame(rows).groupby("policy").sum()
    return df.assign(brier=df.squared/df.rows, change_rate=df.changes/df.rows,
                     success=df.wins/df.pairs, mean_shift=df.hours/df.changes,
                     mean_entries=df.total/df.shared)


if __name__ == "__main__":
    data = Data(2026)
    fitted = joblib.load(WORK/"models.joblib")
    rows = []
    for days in issues("test"):
        x, base, _, mask, actual, _ = data.batch(days, 14)
        rows.extend(compare(actual, data.cuts, *grids(fitted, x, base, mask)))
    results = report(rows)
    results.to_csv(OUT/"departure_policy.csv")
    print(results.to_string())
