"""Refresh an isolated planner cache. No writes to the research dataset."""
import json
import os
from datetime import date, datetime, timedelta

from scripts.check_freshness import source_status
from scripts.forecast import build
from scripts.generate_forecast_tool import NY, ROOT, render
from scripts.refresh_snapshot import csv_download
from src.config import CURRENT_URL
from src.fetcher import refresh_month
from src.query import get_connection
from src.writer import atomic_file

CACHE = ROOT / "data/cache/planner"
PUBLIC = ROOT / "visualizations"


def reference_year(today):
    return today.year - (2 if today.month == 1 else 1)


def check_feed(now, observed, previous):
    if not timedelta(0) <= now - observed <= timedelta(days=21):
        raise ValueError(f"Future or stale MTA observation: {observed}")
    if previous and observed < datetime.fromisoformat(previous["through"]):
        raise ValueError("Feed moved backwards")


def ingest(latest, year, changed):
    # 2025 already has a validated profile in Git. Cache newer years only.
    first_day = start = date(max(2026, year), 1, 1)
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
        first, last, days = db.sql("""
            SELECT min(transit_timestamp), max(transit_timestamp),
                   count(distinct transit_timestamp::date) FROM ridership
        """).fetchone()
    if (first is None or first.date() > first_day or last != latest.replace(tzinfo=None)
            or days != (last.date() - first.date()).days + 1):
        raise ValueError("Incomplete cache or changed feed")


def refresh():
    now = datetime.now(NY)
    _, updated, observed = source_status()
    state_path = PUBLIC / "planner_state.json"
    previous = json.loads(state_path.read_text()) if state_path.exists() else {}
    check_feed(now, observed, previous)
    baseline = json.loads((PUBLIC / "forecast_data.json").read_text())
    year = reference_year(now.date())
    state = dict(through=observed.isoformat(), updated=updated.isoformat())
    changed = any(previous.get(k) != v for k, v in state.items())
    marker = CACHE / "version.json"
    version_key = json.dumps(state, sort_keys=True)
    cached = marker.read_text() if marker.exists() else None
    ingest(observed, year, changed or cached != version_key)
    profile = baseline
    if year > baseline["year"]:
        cutoffs = {key: row["threshold"] for key, row in baseline["stations"].items()}
        profile = build(year, root=CACHE, cutoffs=cutoffs)
        state["profile"] = profile
    stations = profile["stations"]
    if (profile["year"] != year or len(stations) != 428
            or len({s["name"] for s in stations.values()}) != len(stations)
            or any(len(s["slots"]) != 168 or not s["name"]
                   or any(not 0 <= hits <= n <= 53 for hits, n in s["slots"])
                   for s in stations.values())):
        raise ValueError("Unexpected planner year or station coverage")
    html = render(dict(profile, through=state["through"]), now.date())
    _, version, latest = source_status()
    if (version, latest) != (updated, observed):
        raise ValueError("Source changed during refresh. Retry.")
    with atomic_file(marker) as tmp:
        tmp.write_text(version_key)
    with atomic_file(state_path) as tmp:
        tmp.write_text(json.dumps(state, sort_keys=True, separators=(",", ":"), allow_nan=False))
    with atomic_file(PUBLIC / "forecast.html") as tmp:
        tmp.write_text(html)
    report = (f"MTA through {observed.isoformat()} · age {now-observed} · "
              f"reference {year} · 428 stations · feed changed {changed}")
    print(report)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print(report, file=out)


if __name__ == "__main__":
    refresh()
