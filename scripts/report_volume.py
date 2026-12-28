"""Check the predeclared trial criteria and plot saved volume scores offline."""
import json

import matplotlib.pyplot as plt
import pandas as pd

from scripts.volume import OUT


def report():
    scores = pd.read_csv(OUT/"scores.csv").query("stage == 'test'")
    paired = pd.read_csv(OUT/"paired.csv").query("stage == 'test'").set_index("delay")
    base, model = paired.loc[14, ["baseline","challenger"]]
    primary = scores.query("delay == 14").set_index("model")
    a, b = primary.loc[base], primary.loc[model]
    checks = dict(common=scores.groupby("delay").rows.nunique().eq(1).all(),
                  mae=b.mae <= .98*a.mae, interval=paired.loc[14,"high"] < 0,
                  delays=(paired.loc[[7,21],"delta"] < 0).all(),
                  macro=b.macro <= a.macro, bias=abs(b.volume_bias) <= .02)
    result = dict(baseline=base, candidate=model, checks=checks, trial=all(checks.values()))
    (OUT/"decision.json").write_text(json.dumps(result, default=bool, indent=2)+"\n")
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    fig.subplots_adjust(left=.18, right=.97, top=.74, bottom=.17, wspace=.39)
    fig.text(.02,.91,"Hourly entry forecast error across 424 subway complexes",
             fontsize=16, weight="bold", color="#142e36")
    fig.text(.02,.83,"Mean absolute error in entries per station-hour   /   Lower is better",
             color="#425466")
    ax, right = axes
    names = {"R0":"Last match", "R1":"Mean", "R3":"Weighted mean", "R5":"Direct XGBoost",
             "R2":"Median", "R6":"Corrected mean"}
    for i, (key, label) in enumerate(names.items()):
        v = primary.loc[key,"mae"]
        color = {base:"#b15d23", model:"#00796b"}.get(key,"#a2b5bc")
        ax.barh(i, v, color=color, height=.64)
        ax.text(v+1,i,f"{v:.1f}",va="center",fontsize=9)
    ax.set_yticks(range(len(names)), names.values())
    ax.set_xlim(0,72)
    ax.invert_yaxis()
    ax.set_xticks([])
    segments = pd.read_csv(OUT/"segments.csv")
    leads = segments.query("stage=='test' and delay==14 and axis=='lead'")
    for key, label, color in [(base,"Median","#b15d23"), (model,"Corrected mean","#00796b")]:
        sub = leads[leads.model == key].sort_values("value")
        right.plot(sub.value, sub.mae, "o-", label=label, color=color, linewidth=2)
    right.set_ylim(40,53)
    right.set_xlabel("Forecast lead in days")
    right.grid(axis="y", alpha=.2)
    right.legend(frameon=False, ncol=2, fontsize=9, loc="upper center")
    for ax in axes:
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, labelsize=9)
    fig.text(.02,.025,"Retrospective replay   /   February–December 2026   /   14-day publication delay",
             fontsize=9, color="#425466")
    fig.savefig(OUT/"volume.png", dpi=155)


if __name__ == "__main__":
    report()
