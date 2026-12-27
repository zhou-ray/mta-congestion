"""Archive the exact public profile, calendar and UI before observing outcomes."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

import requests

from scripts.generate_forecast_tool import NY, ROOT

URL = "https://zhou-ray.github.io/mta-congestion/visualizations/forecast.html"


def archive():
    response = requests.get(URL, timeout=45)
    response.raise_for_status()
    return save_page(response.content, URL)


def save_page(html, source):
    now = datetime.now(timezone.utc)
    data, _ = json.JSONDecoder().raw_decode(html.decode().split("const data = ", 1)[1])
    today = now.astimezone(NY).date().isoformat()
    future = sorted(d for d in data["days"] if d >= today)[:90][1:]
    if not future or len(data["stations"]) != 428:
        raise ValueError("Expired or incomplete planner")
    folder = ROOT / "data/prospective" / now.strftime("%Y%m%dT%H%M%SZ")
    folder.mkdir(parents=True)
    (folder / "forecast.html").write_bytes(html)
    record = dict(url=source, captured=now.isoformat(), sha256=sha256(html).hexdigest(),
                  through=data["through"], first=future[0], last=future[-1], days=len(future))
    (folder / "manifest.json").write_text(json.dumps(record, indent=2)+"\n")
    print(record)
    return folder


if __name__ == "__main__":
    archive()
