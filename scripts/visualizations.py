"""Build historical map inputs and render the portfolio charts."""
import argparse
import json
import re
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

from scripts.evaluate_2025 import plot_diagnostics
from scripts.forecast import observations, STATION, TIME
from src.query import get_connection

OUT = Path("visualizations")
RESULTS = Path("results/retrospective")


def save(name, data):
    (OUT / name).write_text(json.dumps(data, allow_nan=False, separators=(",", ":")))


def export():
    from src.model import load_bundle
    bundle = load_bundle()
    model = bundle["model"]
    stations = bundle["stations"].set_index(STATION)
    names = json.loads((OUT / "forecast_data.json").read_text())["stations"]
    auc = pd.read_csv(RESULTS / "station.csv", dtype={"station": str}).set_index("station").roc_auc
    with get_connection() as db:
        coords = db.sql("""
            SELECT station_complex_id, avg(latitude) lat, avg(longitude) lon
            FROM ridership WHERE year=2025 GROUP BY 1
        """).df().set_index(STATION)

    rates = {}
    for year in (2023, 2024, 2025):
        frame = observations(f"{year}-01-01", f"{year+1}-01-01", bundle["thresholds"])
        if year < 2025:
            rates[year] = frame.groupby(STATION).high.mean()
            heat = frame.groupby("slot").high.mean().sort_index().tolist()
            del frame
    save("chart_data.json", dict(heat=heat, importance=dict(zip(
        model.get_booster().feature_names, model.feature_importances_.tolist()))))

    weekdays = frame[frame.slot < 120]
    means = weekdays.groupby([STATION, weekdays.slot % 24]).entries.mean()
    scale = means.quantile(.95)

    def point(value):
        return dict(r=round(value, 1), n=round(min(value / scale, 1), 4))

    daily, meta, markers = {}, {}, []
    for key, info in names.items():
        name = info["name"]
        if name in daily:
            raise ValueError(f"Duplicate station label {name}")
        lines = sorted(set(re.findall(r'(?<=[(,])[A-Z0-9]+(?=[,)])', name)))
        row = stations.loc[key]
        attrs = dict(borough=info["borough"], num_lines=int(row.num_lines),
                     station_tier=int(row.station_tier))
        meta[name] = dict(**attrs, lines=lines)
        position = coords.loc[key].to_dict()
        daily[name] = dict(**position, hours={str(h): point(v) for h, v in means.loc[key].items()})
        rate = rates[2024][key]
        markers.append(dict(**position, **attrs, id=key, name=name, auc=auc[key],
                            congestion_rate=rate, drift=rate-rates[2023][key]))
    week = {}
    sample = frame[(frame[TIME] >= "2025-10-06") & (frame[TIME] < "2025-10-13")]
    for time, group in sample.groupby(TIME):
        week[str(time)] = {names[k]["name"]: point(v) for k, v in
                           group.sort_values(STATION).set_index(STATION).entries.items()}
    save("station_data.json", markers)
    save("animation_data.json", dict(daily=daily, week=week, meta=meta, scale=scale,
         all_lines=sorted({line for m in meta.values() for line in m["lines"]})))


def charts():
    plot_diagnostics(RESULTS)
    data = json.loads((OUT / "chart_data.json").read_text())
    stations = pd.read_json(OUT / "station_data.json")
    plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False,
                         "axes.titleweight": "bold", "text.color": "#152a43"})

    def finish(filename, title, xlabel="", ylabel=""):
        plt.title(title, loc="left", pad=16)
        plt.xlabel(xlabel)
        plt.ylabel(ylabel)
        plt.tight_layout()
        plt.savefig(OUT / (filename + ".png"), dpi=165)
        plt.close()

    heat = pd.Series(data["heat"]).to_numpy().reshape(7, 24)
    plt.figure(figsize=(10, 4))
    plt.imshow(100 * heat, aspect="auto", cmap="viridis")
    plt.colorbar(label="High demand (%)")
    plt.yticks(range(7), "Mon Tue Wed Thu Fri Sat Sun".split())
    plt.xticks(range(24))
    finish("1_congestion_heatmap", "When do stations reach high demand?  ·  2024", "New York hour")
    plt.hist(stations.drift * 100, bins=24, color="#097973")
    plt.axvline(0, color="#172847")
    finish("2_drift_chart", "Change in high-demand share, 2023 to 2024", "Percentage points", "Stations")
    pd.Series(data["importance"]).nlargest(10).sort_values().plot.barh(color="#097973")
    finish("3_feature_importance", "XGBoost  ·  Top ten features by normalized gain")

    def lines(source, fields, filename, title):
        table = pd.read_csv(RESULTS / (source + ".csv"), index_col=0)
        ax = table[list(fields)].rename(columns=fields).plot(
            marker="o", figsize=(9, 4), color=["#097973", "#bc4c25"])
        if source == "calibration":
            ax.plot([0, 1], [0, 1], "--", color="gray")
            ax.set_xlabel("Mean model score")
        elif source != "target_hour":
            ax.set_xticks(range(len(table)), table.index, rotation=35, ha="right")
            ax.set_xlabel("")
        else:
            ax.set_xlabel("Target hour in New York")
        ax.grid(axis="y", alpha=.2)
        finish(filename, title + "  ·  Jan 2025 – Dec 16, 2026", ax.get_xlabel())

    auc = {"roc_auc": "ROC-AUC"}
    scores = {"precision": "Precision", "recall": "Recall"}
    lines("target_month", {**auc, "average_precision": "Average precision"},
          "4_performance_progression", "Monthly ranking metrics")
    lines("borough", scores, "5_borough_performance", "Classification by borough")
    lines("target_hour", {"mean_score": "Mean score", "prevalence": "High-demand share"},
          "6_predicted_vs_actual_hour", "Scores vs. observed demand")
    lines("borough", auc, "7_auc_by_borough", "Ranking by borough")
    lines("calibration", {"observed": "High-demand share"}, "8_calibration_curve", "Calibration")
    lines("target_month", scores, "9_performance_over_time", "Monthly classification")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--saved", action="store_true", help="Render using committed summaries only")
    if not parser.parse_args().saved:
        export()
    charts()
