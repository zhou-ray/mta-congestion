"""Build an offline planner beside a private paired forecast."""
import json
from pathlib import Path

import numpy as np

from scripts.generate_forecast_tool import ROOT
from src.writer import atomic_file


def build(folder):
    html = (folder/"forecast.html").read_text()
    page = json.JSONDecoder().raw_decode(html.split("const data = ", 1)[1])[0]
    with np.load(folder/"shadow.npz", allow_pickle=False) as a:
        days = a["dates"].astype("datetime64[D]").astype(str).tolist()
        stations = [page["stations"][key] for key in a["ids"]]
        for station in stations:
            del station["slots"]
        data = dict(days=days, stations=stations, end=page["end"], issued=page["generated"])
        for key in ("control", "candidate"):
            p = a[key]
            if p.shape != (len(days), len(stations), 24) or np.any((p < 0) | (p > 1)):
                raise ValueError("Invalid forecast grid")
            data[key] = np.where(np.isnan(p), -1, p).ravel().tolist()
    template = Path(__file__).with_name("preview.html").read_text()
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    output = folder/"preview.html"
    with atomic_file(output) as tmp:
        tmp.write_text(template.replace("/*DATA*/", payload))
    return output


if __name__ == "__main__":
    folders = sorted((ROOT/"data/prospective").glob("*/shadow.npz"))
    if not folders:
        raise SystemExit("Run python -m scripts.shadow_refresh first")
    print(build(folders[-1].parent))
