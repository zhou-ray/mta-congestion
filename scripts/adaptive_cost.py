"""Time one complete profile rebuild from local Parquet in a fresh process."""
import json
import subprocess
import resource
import sys
from time import perf_counter

import numpy as np
import pandas as pd

from scripts.adaptive import IDS, OUT, counts, rates, window
from scripts.adaptive_report import finalists
from scripts.forecast import STATION, TIME, observations


def benchmark(config):
    model, weeks, half, prior = config
    baseline = json.loads(Path("visualizations/forecast_data.json").read_text())
    cuts = {sid: baseline["stations"][sid]["threshold"] for sid in IDS}
    start, end = window(pd.Timestamp("2026-11-28"), 14, weeks)
    tick = perf_counter()
    frame = observations(start.date(), (end+pd.Timedelta(days=1)).date(), cuts)
    history = np.full(((end-start).days+1,len(IDS),24), np.nan, dtype="float32")
    history[(frame[TIME]-start).dt.days, pd.Index(IDS).get_indexer(frame[STATION]),
            frame[TIME].dt.hour] = frame.high
    loaded = perf_counter()
    stats = counts(history, end.weekday(), half)
    p = rates(stats, prior)
    if model == "M0":
        frozen = np.array([baseline["stations"][s]["slots"] for s in IDS])
        for i, a in enumerate(stats[:2]):
            np.testing.assert_array_equal(a.transpose(1,0,2).reshape(len(IDS),168), frozen[:,:,i])
    built = perf_counter()
    payload = {}
    for i, sid in enumerate(IDS):
        payload[sid] = [[round(float(v),6) if np.isfinite(v) else None,int(n)]
                        for v,n in zip(p[:,i].flat,stats[1][:,i].flat)]
    size = len(json.dumps(payload, separators=(",", ":")).encode())
    return dict(model=model, station_hours=len(frame), input_days=len(history),
                read_seconds=loaded-tick, frequency_seconds=built-loaded,
                total_seconds=perf_counter()-tick, slots_json_bytes=size,
                peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss *
                (1 if sys.platform=="darwin" else 1024))


if __name__ == "__main__":
    if len(sys.argv) == 2:
        print(json.dumps(benchmark(finalists()[int(sys.argv[1])])))
    else:
        rows = [json.loads(subprocess.check_output(
            [sys.executable, "-m", "scripts.adaptive_cost", str(i)])) for i in range(7)]
        pd.DataFrame(rows).to_csv(OUT/"costs.csv", index=False)
