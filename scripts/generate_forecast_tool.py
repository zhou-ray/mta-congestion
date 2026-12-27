"""Render a standalone planner using only the committed profile and standard library."""
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[1]


def calendar(start):
    # An extra week keeps a rolling 90 days between Monday builds.
    days = {}
    for i in range(97):
        day = start + timedelta(days=i)
        hours = [datetime(day.year, day.month, day.day, h, tzinfo=NY) for h in range(24)]
        skip = [t.hour for t in hours if t.utcoffset() != t.replace(fold=1).utcoffset()]
        days[day.isoformat()] = dict(weekday=day.weekday(), skip=skip)
    return days


def render(profile, today):
    if "start" in profile:
        start = date.fromisoformat(profile["start"])
        end = date.fromisoformat(profile["end"])
        if end-start != timedelta(days=363) or end >= today:
            raise ValueError("Expected 364 completed days")
    elif today < date(profile["year"] + 1, 2, 1):
        raise ValueError("Allow January for publication of the previous year's data")
    data = dict(profile, days=calendar(today), generated=today.isoformat())
    template = Path(__file__).with_name("planner.html").read_text()
    return template.replace("/*PROFILE*/", json.dumps(data, sort_keys=True, separators=(",", ":")).replace("<", r"\u003c"))


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixed", action="store_true", help="Render the frozen annual fallback")
    args = parser.parse_args()
    folder = ROOT / "visualizations"
    data = json.loads((folder / "forecast_data.json").read_text())
    state = folder / "planner_state.json"
    if state.exists() and not args.fixed:
        latest = json.loads(state.read_text())
        data = dict(latest.get("profile", data), through=latest["through"])
    html = render(data, datetime.now(NY).date())
    (folder / "forecast.html").write_text(html, encoding="utf-8")
