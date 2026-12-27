"""Matched two-hour benchmark on the December 2026 research snapshot."""
import json
from pathlib import Path
from time import perf_counter

import duckdb
import numpy as np
import pandas as pd
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder

from scripts.experiment import manifest
from src.dataset import TRAIN, VALIDATION, batches
from src.features import HISTORY, STATION, TIME, ZONE, add_holiday_features
from src.model import FEATURE_COLS, TARGET_COL, load_bundle, train

OUT = Path("results/benchmark")
CACHE = Path("data/cache/benchmark")
PERIODS = dict(train=TRAIN, validation=VALIDATION, calibration=("2025-01-01", "2026-01-01"),
               test=("2026-02-01", "2026-12-17"))
STATIC = [c for c in FEATURE_COLS if c not in HISTORY]
CATEGORIES = [STATION, "slot", "holiday"]


def prepare():
    expected = json.loads(Path("results/retrospective/manifest.json").read_text())
    actual = manifest()
    for key in ("parquet_sha256", "bundle_sha256", "features"):
        if actual[key] != expected[key]:
            raise ValueError(f"Snapshot mismatch: {key}")
    bundle = load_bundle()
    CACHE.mkdir(parents=True, exist_ok=True)
    for split, period in PERIODS.items():
        print("Preparing", split, flush=True)
        parts = []
        for df in batches(period, bundle["stations"], bundle["thresholds"]):
            t = df.target_timestamp
            elapsed = t.dt.tz_localize(ZONE) - df[TIME].dt.tz_localize(ZONE)
            if not elapsed.eq(pd.Timedelta(hours=2)).all() or t.max() >= pd.Timestamp(period[1]):
                raise ValueError("Invalid horizon or split")
            x = df[FEATURE_COLS].astype("float32")
            x[STATION] = df[STATION]
            x["slot"] = (24*t.dt.weekday + t.dt.hour).astype("int16")
            x["holiday"] = add_holiday_features(pd.DataFrame({TIME: t})).is_holiday
            x["target"] = t
            x["y"] = df[TARGET_COL].astype("int8")
            parts.append(x)
        frame = pd.concat(parts, ignore_index=True)
        if frame.duplicated([STATION, "target"]).any() or frame.isna().any().any():
            raise ValueError("Duplicate keys or missing values")
        print(len(frame), flush=True)
        duckdb.from_df(frame).write_parquet(str(CACHE / f"{split}.parquet"))
        del frame, parts


def read(split, columns=None):
    table = duckdb.read_parquet(str(CACHE / f"{split}.parquet"))
    return (table.select(*columns) if columns else table).df()


def planner_scores(frame, planner):
    if planner["year"] != 2025:
        raise ValueError("Expected frozen 2025 planner")
    stations = planner["stations"]
    slots = np.array([s["slots"] for s in stations.values()])
    index = pd.Index(stations.keys()).get_indexer(frame[STATION])
    if (index < 0).any():
        raise ValueError("Unknown station")
    hits, n = slots[index, frame.slot.to_numpy()].T
    return np.divide(hits, n, out=np.full(len(frame), np.nan), where=n >= planner["minimum"])


def compare():
    OUT.mkdir(parents=True, exist_ok=True)
    costs = []

    def timed(name, fit, predict):
        start = perf_counter()
        model = fit()
        middle = perf_counter()
        values = predict(model)
        costs.append(dict(model=name, fit_seconds=middle-start,
                          score_seconds=perf_counter()-middle))
        return values

    test = read("test")
    planner = json.loads(Path("visualizations/forecast_data.json").read_text())
    supported = planner_scores(test, planner)
    total = len(test)
    test = test.loc[np.isfinite(supported)].reset_index(drop=True)
    scores = test[["target", "holiday", "station_tier", "y"]].copy()
    scores["planner_2025"] = timed("planner_2025", lambda: planner,
                                   lambda p: planner_scores(test, p))
    costs[-1]["fit_seconds"] = None
    tr = read("train", CATEGORIES + ["y"])
    scores["global"] = timed("global", lambda: tr.y.mean(), lambda p: np.full(len(test), p))
    scores["station"] = timed("station", lambda: tr.groupby(STATION).y.mean(),
                              lambda p: test[STATION].map(p))
    keys = [STATION, "slot"]
    scores["frequency"] = timed("frequency", lambda: tr.groupby(keys).y.mean(),
        lambda p: p.reindex(pd.MultiIndex.from_frame(test[keys])).to_numpy())
    scores["frequency"] = scores.frequency.fillna(scores.station)
    logistic = make_pipeline(OneHotEncoder(handle_unknown="ignore"),
                             LogisticRegression(solver="newton-cholesky", max_iter=100, tol=1e-7))
    scores["logistic"] = timed("logistic", lambda: logistic.fit(tr[CATEGORIES], tr.y),
                               lambda m: m.predict_proba(test[CATEGORIES])[:, 1])
    if logistic[-1].n_iter_[0] >= logistic[-1].max_iter:
        raise ValueError("Logistic regression failed to converge")
    del tr
    for name, features in [("static", STATIC), ("full", FEATURE_COLS)]:
        print("Fitting", name, flush=True)
        tr = read("train", features + ["y"])
        val = read("validation", features + ["y"])
        y, vy = tr.pop("y"), val.pop("y")
        model = train(tr, y)
        x = test[features]
        scores[name] = timed(name,
            lambda: model.fit(tr, y, eval_set=[(val, vy)], verbose=False),
            lambda m: m.predict_proba(x)[:, 1])
        costs[-1]["rounds"] = model.best_iteration + 1
        del tr, val, y, vy
        cal = read("calibration", features + ["y"])
        labels = cal.pop("y")
        margin = model.predict(cal, output_margin=True).astype(float)
        test_margin = model.predict(x, output_margin=True).astype(float)
        prob = model.predict_proba(cal)[:, 1].astype(float)
        del cal, x
        scores[name+"_platt"] = timed(name+"_platt",
            lambda: LogisticRegression(C=1e6, tol=1e-9).fit(margin[:, None], labels),
            lambda m: m.predict_proba(test_margin[:, None])[:, 1])
        scores[name+"_isotonic"] = timed(name+"_isotonic",
            lambda: IsotonicRegression(out_of_bounds="clip").fit(prob, labels),
            lambda m: m.predict(scores[name].to_numpy(dtype=float)))
    if scores.isna().any().any():
        raise ValueError("Missing prediction")
    duckdb.from_df(scores).write_parquet(str(CACHE / "scores.parquet"))
    pd.DataFrame(costs).to_csv(OUT / "costs.csv", index=False)
    sizes = {k: duckdb.read_parquet(str(CACHE / f"{k}.parquet")).shape[0] for k in PERIODS}
    sizes["supported"] = len(test)
    sizes["excluded"] = total - len(test)
    (OUT / "coverage.json").write_text(json.dumps(sizes, indent=2)+"\n")


def segments(frame):
    t = frame.target.dt
    weekday = t.weekday < 5
    peak = weekday & (t.hour.between(7, 9) | t.hour.between(16, 18))
    return {"month": t.strftime("%Y-%m"), "weekday": weekday, "weekday_peak": peak,
            "holiday": frame.holiday, "volume_quartile": frame.station_tier.astype(int)}


def measure(y, p):
    from sklearn.metrics import average_precision_score, log_loss, roc_auc_score
    p = np.asarray(p, dtype=float)
    if not (np.isfinite(p) & (p >= 0) & (p <= 1)).all():
        raise ValueError("Invalid probabilities")
    bins = np.minimum((10*p).astype(int), 9)
    ece = abs(np.bincount(bins, weights=p-y)).sum()/len(y)
    both = 0 < y.sum() < len(y)
    return dict(rows=len(y), prevalence=y.mean(), mean_score=p.mean(),
                roc_auc=roc_auc_score(y, p) if both else None,
                average_precision=average_precision_score(y, p) if both else None,
                brier=np.mean((p-y)**2), log_loss=log_loss(y, p, labels=[0, 1]), ece=ece)


def paired(frame, names):
    # Resample the same weeks for every station and model to preserve shared shocks.
    day = (frame.target - frame.target.min().normalize()).dt.days
    losses = frame[names].astype(float).sub(frame.y, axis=0).pow(2).groupby(day//7)
    sums, counts = losses.sum(), losses.size().to_numpy()
    rng = np.random.default_rng(42)
    weights = rng.multinomial(len(counts), np.full(len(counts), 1/len(counts)), size=5000)
    sample = (weights @ sums.to_numpy()) / (weights @ counts)[:, None]
    resampled = pd.DataFrame(sample, columns=names)
    means = sums.sum()/counts.sum()
    rows = []
    for ref in ["frequency", "planner_2025", "static", "full"]:
        for name in names:
            if name != ref:
                lo, hi = np.quantile(resampled[name]-resampled[ref], [.025, .975])
                rows.append(dict(model=name, reference=ref, delta=means[name]-means[ref],
                                 lower=lo, upper=hi))
    return pd.DataFrame(rows)


def diagnostics(frame, names):
    holidays = frame.loc[frame.holiday == 1]
    losses = holidays[names].astype(float).sub(holidays.y, axis=0).pow(2)
    losses.groupby(holidays.target.dt.date).mean().to_csv(OUT / "holiday_brier.csv")
    rates = frame.planner_2025
    extremes = {"exact_zero_or_one": int(rates.isin([0, 1]).sum()),
                "opposite_outcome": int(((rates-frame.y).abs() == 1).sum())}
    (OUT / "planner_extremes.json").write_text(json.dumps(extremes, indent=2)+"\n")


def report():
    frame = read("scores")
    names = frame.columns.drop(["target", "holiday", "station_tier", "y"]).tolist()
    diagnostics(frame, names)
    paired(frame, names).to_csv(OUT / "paired_brier.csv", index=False)
    y = frame.y.to_numpy()
    overall = pd.DataFrame([dict(model=n, **measure(y, frame[n])) for n in names])
    overall.to_csv(OUT / "overall.csv", index=False)
    print(overall.round(5).to_string(index=False), flush=True)
    rows = []
    for axis, groups in segments(frame).items():
        print("Reporting", axis, flush=True)
        for value, ix in frame.groupby(groups).indices.items():
            for name in names:
                rows.append(dict(segment=axis, value=value, model=name,
                                 **measure(y[ix], frame[name].to_numpy()[ix])))
    pd.DataFrame(rows).to_csv(OUT / "segments.csv", index=False)


if __name__ == "__main__":
    prepare()
    compare()
    report()
