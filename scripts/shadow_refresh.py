"""Private planner refresh, paired forecast capture and delayed outcome scoring."""
from datetime import datetime
import json

import joblib
import numpy as np
import pandas as pd

from scripts.archive_planner import save_page
from scripts.departures import compare, report
from scripts.forecast import observations
from scripts.operational import Data, IDS, WORK
from scripts.operational_checks import shadow
from scripts.update_planner import CACHE, NY, ROOT, refresh
from src.features import STATION, TIME
from src.writer import atomic_file

ARCHIVE = ROOT/"data/prospective"
CURRENT = ARCHIVE/"current"


def history(end):
    data = Data()
    data.start = end - pd.Timedelta(days=391)
    frame = observations(data.start.date(), (end + pd.Timedelta(days=1)).date(),
                         dict(zip(IDS, data.cuts[:, 0])), root=CACHE)
    if frame[TIME].dt.normalize().nunique() != 392:
        raise ValueError("Incomplete shadow history")
    data.entries = np.full((392, len(IDS), 24), np.nan, dtype="float32")
    data.entries[(frame[TIME]-data.start).dt.days, pd.Index(IDS).get_indexer(frame[STATION]),
                 frame[TIME].dt.hour] = frame.entries
    return data


def score(data, path):
    with np.load(path, allow_pickle=False) as saved:
        dates = pd.DatetimeIndex(saved["dates"])
        issued = datetime.fromisoformat(str(saved["captured"])).astimezone(NY).date()
        if not np.array_equal(saved["ids"], IDS) or dates.min().date() <= issued:
            raise ValueError("Invalid forecast identity or issue date")
        offsets = (dates-data.start).days
        available = offsets < len(data.entries)
        if not available.any() or offsets.min() < 0:
            return
        actual = data.entries[offsets[available]]
        results = report(compare(actual, data.cuts, saved["control"][available],
                                 saved["candidate"][available]))
        results["through"] = dates[available].max().date()
        results["days"] = available.sum()
        results["model_sha256"] = str(saved["model_sha256"])
        with atomic_file(path.with_name("scores.csv")) as tmp:
            results.to_csv(tmp)
        print(path.parent.name, "scored through", dates[available].max().date())


def run():
    refresh(CURRENT, extra_days=28)
    profile = json.loads((CURRENT/"planner_state.json").read_text())["profile"]
    data = history(pd.Timestamp(profile["end"]))
    today = datetime.now(NY).date()
    captured = False
    for path in sorted(ARCHIVE.glob("*/shadow.npz")):
        score(data, path)
        with np.load(path, allow_pickle=False) as saved:
            issued = datetime.fromisoformat(str(saved["captured"])).astimezone(NY).date()
            captured |= issued == today
    if captured:
        print("Already issued today. Retaining the original forecast.")
        return
    fitted = joblib.load(WORK/"models.joblib")
    folder = save_page((CURRENT/"forecast.html").read_bytes(), "local rolling refresh")
    shadow(data, fitted, folder)


if __name__ == "__main__":
    run()
