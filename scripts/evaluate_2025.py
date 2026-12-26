"""Evaluate the fixed two-hour classifier and write aggregate diagnostics."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import (average_precision_score, brier_score_loss, confusion_matrix,
                             log_loss, precision_recall_curve, roc_auc_score, auc)

from src.config import PROJECT_ROOT
from src.dataset import EVALUATION, batches
from src.model import FEATURE_COLS, load_bundle


def metrics(frame, curve=False):
    y = frame.actual.to_numpy()
    p = frame.probability.to_numpy(dtype=float)
    tn, fp, fn, tp = map(int, confusion_matrix(y, p > 0.5, labels=[0, 1]).ravel())
    both = 0 < tp + fn < len(y)
    result = dict(rows=len(y), prevalence=float(y.mean()), mean_score=float(p.mean()),
                  roc_auc=roc_auc_score(y, p) if both else None,
                  average_precision=average_precision_score(y, p) if both else None,
                  precision=tp/(tp+fp) if tp+fp else None,
                  recall=tp/(tp+fn) if tp+fn else None,
                  f1=2*tp/(2*tp+fp+fn) if tp+fp+fn else None,
                  accuracy=(tn+tp)/len(y), brier=brier_score_loss(y, p),
                  log_loss=log_loss(y, p, labels=[0, 1]), tn=tn, fp=fp, fn=fn, tp=tp)
    if curve and both:
        precision, recall, _ = precision_recall_curve(y, p)
        result["pr_auc_trapezoid"] = auc(recall, precision)
    return result


def score(bundle):
    stations = bundle["stations"]
    borough = stations.filter(regex="^borough_").idxmax(axis=1).str.removeprefix("borough_")
    lookup = dict(zip(stations.station_complex_id, borough))
    for df in batches(EVALUATION, stations, bundle["thresholds"]):
        print(f"Scoring {df.transit_timestamp.min()} through {df.transit_timestamp.max()}", flush=True)
        yield pd.DataFrame(dict(station=df.station_complex_id,
                                borough=df.station_complex_id.map(lookup),
                                origin=df.transit_timestamp, target=df.target_timestamp,
                                actual=df.is_congested,
                                probability=bundle["model"].predict_proba(df[FEATURE_COLS])[:, 1]))


def report(frame, output):
    output.mkdir(parents=True, exist_ok=True)
    overall = metrics(frame, curve=True)
    overall.update(stations=frame.station.nunique(), first_origin=str(frame.origin.min()),
                   last_origin=str(frame.origin.max()), last_target=str(frame.target.max()),
                   decision_rule="score > 0.5")
    for name, group in [("borough", frame.borough), ("station", frame.station),
                        ("target_hour", frame.target.dt.hour),
                        ("target_month", frame.target.dt.to_period("M"))]:
        rows = [{name: key, **metrics(part)} for key, part in frame.groupby(group)]
        pd.DataFrame(rows).to_csv(output / f"{name}.csv", index=False, float_format="%.8f")
    bins = pd.cut(frame.probability, np.linspace(0, 1, 11), include_lowest=True)
    calibration = frame.groupby(bins, observed=True).agg(
        rows=("actual", "size"), mean_score=("probability", "mean"), observed=("actual", "mean"))
    calibration.to_csv(output / "calibration.csv", index_label="score_bin")
    overall["ece_10"] = float(np.average(abs(calibration.mean_score - calibration.observed),
                                         weights=calibration.rows))
    text = json.dumps(overall, indent=2, allow_nan=False)
    (output / "metrics.json").write_text(text + "\n")
    print(text)


def plot_diagnostics(output):
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    bins = pd.read_csv(output / "calibration.csv")
    hours = pd.read_csv(output / "target_hour.csv")
    months = pd.read_csv(output / "target_month.csv")
    fig, (cal, hourly, trend) = plt.subplots(1, 3, figsize=(13, 4), layout="constrained")
    navy, teal, amber = "#19334B", "#007F76", "#BE521A"
    for ax in (cal, hourly, trend):
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors=navy)
        ax.grid(axis="y", color="#E1E8EC")
        ax.set_axisbelow(True)
    cal.plot([0, 1], [0, 1], "--", color="#AAB8C3")
    cal.plot(bins.mean_score, bins.observed, "o-", color=teal, ms=5)
    cal.set(xlim=(0, 1), ylim=(0, 1), xlabel="Mean model score", ylabel="Observed congestion rate")
    cal.set_title("Calibration", loc="left", color=navy, weight="bold")
    hourly.plot(hours.target_hour, hours.mean_score, color=amber, label="Mean score")
    hourly.plot(hours.target_hour, hours.prevalence, color=teal, label="Observed rate")
    hourly.set(xticks=[0, 4, 8, 12, 16, 20, 23], xlabel="New York hour")
    hourly.set_ylim(bottom=0)
    hourly.legend(frameon=False, fontsize=9)
    hourly.set_title("By target hour", loc="left", color=navy, weight="bold")
    for ax in (hourly, cal):
        ax.yaxis.set_major_formatter(PercentFormatter(1))
    trend.plot(months.index, months.roc_auc, "o-", color=teal, ms=4)
    ticks = months.index[::3]
    trend.set(xticks=ticks, xticklabels=months.target_month[ticks], xlabel="Target month")
    trend.tick_params(axis="x", labelsize=8)
    trend.set_title("Monthly ROC-AUC", loc="left", color=navy, weight="bold")
    fig.savefig(output / "diagnostics.png", dpi=145)
    plt.close(fig)


if __name__ == "__main__":
    predictions = pd.concat(score(load_bundle()), ignore_index=True)
    output = Path(PROJECT_ROOT) / "results" / "retrospective"
    report(predictions, output)
    plot_diagnostics(output)
