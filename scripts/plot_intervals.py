"""Render the Sprint 14 diagnostic from saved aggregates."""
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.ticker import PercentFormatter

ROOT = Path("results/intervals")


def plot():
    rows = pd.read_csv(ROOT/"scores.csv").query("delay==14 and axis=='band'")
    fig, ax = plt.subplots(figsize=(9,4.7))
    fig.subplots_adjust(top=.74, left=.09, right=.96, bottom=.2)
    fig.text(.05,.91,"One margin misses most high-volume hours", weight="bold",
             size=17, color="#142e36")
    fig.text(.05,.83,"Share of observed entry counts inside the 90% prediction interval",
             color="#425466", size=11)
    ax.axhline(.9, ls="--", color="#819299", lw=1)
    for method, label, color in [("conditional","By volume and day type","#00796b"),
                                 ("pooled","One margin for all","#b15d23")]:
        frame = rows[rows.method==method].sort_values("value", key=lambda x:x.astype(int))
        ax.plot(range(len(frame)), frame.coverage, "o-", label=label, color=color, lw=2.5)
    ax.set_xticks(range(len(frame)),[f"{int(x):,}" for x in frame.value])
    ax.set_ylim(0,1.04)
    ax.set_xlabel("Predicted hourly entries   /   Lower edge of each band", labelpad=9)
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.grid(axis="y",alpha=.15)
    ax.legend(frameon=False, loc="lower left")
    ax.tick_params(length=0,labelsize=9)
    ax.spines[:].set_visible(False)
    fig.text(.05,.025,"424 subway complexes   /   February–December 2026 replay   /   14-day publication delay",
             size=9,color="#425466")
    fig.savefig(ROOT/"coverage.png",dpi=160)


if __name__ == "__main__":
    plot()
