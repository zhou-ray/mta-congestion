"""Refresh an isolated planner cache. No writes to the research dataset."""
import json
import os
from datetime import datetime, timedelta

from scripts.check_freshness import source_status
from scripts.forecast import build_period
from scripts.generate_forecast_tool import NY, ROOT, render
from scripts.refresh_snapshot import csv_download
from src.config import CURRENT_URL
from src.fetcher import refresh_month
from src.query import get_connection
from src.writer import atomic_file

CACHE = ROOT / "data/cache/planner"
PUBLIC = ROOT / "visualizations"


def reference_window(observed):
    """Half-open interval of 52 weeks ending at the last complete local day."""
    end = observed.date() + timedelta(days=int(observed.hour == 23))
    return end - timedelta(weeks=52), end


def check_feed(now, observed, previous):
    if not timedelta(0) <= now - observed <= timedelta(days=21):
        raise ValueError(f"Future or stale MTA observation: {observed}")
    if previous and observed < datetime.fromisoformat(previous["through"]):
        raise ValueError("Feed moved backwards")


def ingest(latest, first_day, changed):
    start = first_day.replace(day=1)
    current = latest.date().replace(day=1)
    overlap = (current - timedelta(days=1)).replace(day=1)
    while start <= current:
        end = (start + timedelta(days=32)).replace(day=1)
        path = CACHE / f"year={start.year}/month={start.month}/data.parquet"
        if not path.exists() or (changed and start >= overlap):
            refresh_month(CURRENT_URL, start, end, force=True,
                          destination=path, loader=csv_download)
        start = end
    with get_connection(CACHE) as db:
        last, days = db.execute("""
            SELECT max(transit_timestamp), count(distinct transit_timestamp::date)
            FROM ridership WHERE transit_timestamp >= ?
        """, [first_day]).fetchone()
    if last != latest.replace(tzinfo=None) or days != (latest.date()-first_day).days+1:
        raise ValueError("Incomplete cache or changed feed")


def refresh(output=None, extra_days=0):
    output = PUBLIC if output is None else output
    output.mkdir(parents=True, exist_ok=True)
    now = datetime.now(NY)
    _, updated, observed = source_status()
    state_path = output / "planner_state.json"
    prior = state_path if state_path.exists() else PUBLIC / "planner_state.json"
    previous = json.loads(prior.read_text()) if prior.exists() else {}
    check_feed(now, observed, previous)
    baseline = json.loads((PUBLIC / "forecast_data.json").read_text())
    start, end = reference_window(observed)
    state = dict(through=observed.isoformat(), updated=updated.isoformat())
    changed = any(previous.get(k) != v for k, v in state.items())
    marker = CACHE / "version.json"
    version_key = json.dumps(state, sort_keys=True)
    cached = marker.read_text() if marker.exists() else None
    ingest(observed, start - timedelta(days=extra_days), changed or cached != version_key)
    cutoffs = {key: row["threshold"] for key, row in baseline["stations"].items()}
    profile = build_period(start, end, cutoffs, CACHE)
    profile.update(start=start.isoformat(), end=(end-timedelta(days=1)).isoformat())
    stations = profile["stations"]
    if (len(stations) != 428 or stations.keys() != cutoffs.keys()
            or len({s["name"] for s in stations.values()}) != len(stations)
            or any(len(s["slots"]) != 168 or not s["name"]
                   or any(not 0 <= hits <= n <= 52 for hits, n in s["slots"])
                   for s in stations.values())):
        raise ValueError("Unexpected rolling profile or station coverage")
    state["profile"] = profile
    html = render(dict(profile, through=state["through"]), now.date())
    _, version, latest = source_status()
    if (version, latest) != (updated, observed):
        raise ValueError("Source changed during refresh. Retry.")
    with atomic_file(marker) as tmp:
        tmp.write_text(version_key)
    with atomic_file(state_path) as tmp:
        tmp.write_text(json.dumps(state, sort_keys=True, separators=(",", ":"), allow_nan=False))
    with atomic_file(output / "forecast.html") as tmp:
        tmp.write_text(html)
    report = (f"MTA through {observed.isoformat()} · age {now-observed} · "
              f"reference {start} to {profile['end']} · 428 stations · feed changed {changed}")
    print(report)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print(report, file=out)


if __name__ == "__main__":
    refresh()
