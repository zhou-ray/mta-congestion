"""Render the Sprint 9 scorecard from aggregate CSVs without local ridership."""
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

OUT = Path("results/benchmark")
LABELS = {
    "global": "Global rate", "station": "Station rate",
    "frequency": "Station × weekday × hour", "logistic": "Logistic regression",
    "planner_2025": "2025 planner", "static": "XGBoost · no lags",
    "static_platt": "  + Platt", "static_isotonic": "  + isotonic",
    "full": "XGBoost · recent counts", "full_platt": "  + Platt",
    "full_isotonic": "  + isotonic",
}


def plot():
    data = pd.read_csv(OUT / "overall.csv").set_index("model").loc[list(LABELS)]
    y = np.arange(len(data))
    colors = ["#425873"]*4 + ["#00776b"] + ["#2866af"]*3 + ["#ae4a25"]*3
    fig, axes = plt.subplots(1, 3, figsize=(12, 6))
    fig.subplots_adjust(left=.235, right=.96, top=.76, bottom=.13, wspace=.31)
    fig.text(.05, .91, "Two-hour station demand  /  Model comparison",
             fontsize=18, weight="bold", color="#132c47")
    fig.text(.05, .85, f"{data.rows.iloc[0]:,} matched predictions  ·  February 1 – December 16, 2026"
             "  ·  All 428 station IDs", color="#425873")
    for ax, field, title in zip(axes, ["average_precision", "brier", "ece"],
                                ["Average precision ↑", "Brier score ↓", "Calibration error ↓"]):
        values = data[field].to_numpy()
        ax.set_title(title, fontsize=12, loc="left", weight="bold", color="#132c47")
        ax.set(ylim=(len(data)-.5, -.5), xlim=(0, values.max()*1.33))
        ax.set_yticks(y, list(LABELS.values()) if ax is axes[0] else [])
        ax.tick_params(length=0, labelcolor="#425873")
        ax.set_xticks([])
        ax.spines[:].set_visible(False)
        for i, (v, color) in enumerate(zip(values, colors)):
            ax.barh(i, v, color=color, height=.44)
            ax.text(v+.02*values.max(), i, f"{v:.4f}", va="center", fontsize=9, color="#132c47")
        for boundary in [3.5, 4.5, 7.5]:
            ax.axhline(boundary, color="#dae1e9", lw=.8)
    fig.text(.05, .05, "Orange models require recent entries unavailable in the weekly feed."
             "  Calibration error uses 10 equal-width bins.", fontsize=10, color="#425873")
    fig.savefig(OUT / "scorecard.png", dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    plot()
