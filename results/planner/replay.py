"""Optional legacy comparison. See README for the isolated archive import path."""
import json
from pathlib import Path

import holidays
import pandas as pd
import forecast as legacy

from scripts.backtest_planner import START, END, evaluate


def replay():
    model = legacy.load_model("global_congestion_model.pkl")
    stations = legacy.build_station_features().set_index("station_complex_id")
    lags = legacy.build_lag_dict(legacy.build_lag_lookup())
    averages = {s: legacy.get_station_averages(s, lags) for s in lags}
    dates = set(holidays.US(subdiv="NY", years=[2025, 2026]))
    hours = pd.date_range(START, END, freq="h", inclusive="left").to_pydatetime()
    scores = {}
    for sid, row in stations.iterrows():
        features = pd.DataFrame([legacy.build_feature_row_fast(
            sid, hour, lags, averages, row, dates) for hour in hours])
        p = model.predict_proba(features[legacy.FEATURE_COLS])[:, 1]
        scores[sid] = [round(float(v), 3) for v in p]
    return pd.DataFrame(scores, index=hours)


if __name__ == "__main__":
    metrics = evaluate(replay())
    result = {k: v for k, v in metrics.items() if k.startswith("legacy_")}
    Path(__file__).with_name("legacy.json").write_text(json.dumps(result, indent=2) + "\n")
