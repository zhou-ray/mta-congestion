"""Render the 2026 planner comparison from committed aggregate results."""
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

OUT = Path("results/adaptive")
TEAL, NAVY, GREY = "#007568", "#163652", "#647789"


def plot():
    results = pd.read_csv(OUT / "scores.csv").query("delay == 14").set_index("model")
    names = ["Fixed year", "Fixed + Laplace", "Rolling 52 weeks", "Rolling 26 weeks",
             "Weighted 52 weeks", "Rolling + Jeffreys", "Weighted + Jeffreys"]
    fig, axes = plt.subplots(1, 3, figsize=(12, 5.4))
    fig.subplots_adjust(top=.74, bottom=.24, left=.20, right=.97, wspace=.28)
    fig.text(.045,.91,"How much does fresher history help?", color=NAVY, weight="bold", fontsize=18)
    fig.text(.045,.85,"2026 replay   /   14-day publication delay   /   8,651,797 matched forecasts",color=GREY)
    for ax, metric, title in zip(axes, ["brier","log_loss","success"],
                                 ["Brier score ↓", "Log loss ↓", "Quieter suggestions ↑"]):
        x = results[metric]
        ax.set_title(title, color=NAVY, loc="left", fontsize=12, weight="bold")
        ax.set_ylim(6.6,-.6)
        span = x.max()-x.min()
        ax.set_xlim(x.min()-.08*span, x.max()+.58*span)
        ax.set_yticks(range(7), names if ax is axes[0] else [])
        ax.set_xticks([])
        ax.tick_params(length=0,labelcolor=NAVY)
        ax.spines[:].set_visible(False)
        ax.axvline(x.iloc[0], color="#bacad8", linestyle="--", lw=1)
        ax.axhspan(1.55,2.45,color="#e4f5f1")
        for i,v in enumerate(x):
            color = TEAL if i==2 else NAVY if i==0 else GREY
            ax.scatter(v,i,s=54,color=color)
            label = f"{v:.2%}" if metric=="success" else f"{v:.5f}"
            ax.text(v+.07*span,i,label,color=color,va="center",fontsize=9)
    fig.text(.045,.12,"Dashed lines mark the fixed-year planner. Success counts changed departures with both hours observed.", color=GREY)
    fig.text(.045,.065,"Weighted profiles use a 13-week half-life. The 26-week profile missed the coverage requirement.", color=GREY)
    fig.savefig(OUT/"comparison.png",dpi=160)
    plt.close(fig)

    data = pd.read_csv(OUT/"segments.csv",dtype={"value":str})
    fig, axes = plt.subplots(1,2,figsize=(11,4),sharey=True)
    fig.subplots_adjust(bottom=.2, top=.78, right=.975, wspace=.10)
    for ax, axis, labels in zip(axes, ["month","horizon"],
                                ["Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(),
                                 ["1–7","8–30","31–60","61–90"]]):
        part = data[data.axis==axis]
        for model, color, label in [("M0", NAVY,"Fixed 2025"),("M2",TEAL,"Rolling 52 weeks")]:
            ax.plot(labels,part[model],marker="o",color=color,label=label,ms=4)
        ax.set_title("Target month" if axis=="month" else "Forecast horizon in days",loc="left")
        ax.grid(axis="y",alpha=.2)
        ax.spines[["top","right"]].set_visible(False)
        ax.tick_params(labelsize=9)
    axes[0].set_ylabel("Brier score · lower is better")
    axes[1].legend(frameon=False)
    fig.text(.09,.04,"14-day publication delay. December ends on the 16th. Forecast windows overlap.",color=GREY)
    fig.savefig(OUT/"horizons.png",dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    plot()
