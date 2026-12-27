"""Read public posting metadata and the latest New York observation, without ingestion."""
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo

import requests

from src.config import CURRENT_URL


def source_status():
    meta = requests.get(CURRENT_URL.replace("/resource/", "/api/views/"), timeout=30)
    meta.raise_for_status()
    latest = requests.get(CURRENT_URL, params={"$select": "transit_timestamp",
                          "$order": "transit_timestamp DESC", "$limit": 1}, timeout=30)
    latest.raise_for_status()
    checked = parsedate_to_datetime(latest.headers["Date"])
    updated = datetime.fromtimestamp(meta.json()["rowsUpdatedAt"], timezone.utc)
    hour = datetime.fromisoformat(latest.json()[0]["transit_timestamp"])
    observed = hour.replace(tzinfo=ZoneInfo("America/New_York"))
    return checked, updated, observed


def check():
    checked, updated, observed = source_status()
    print("Checked", checked.isoformat())
    print("Latest row update", updated.isoformat())
    print("Latest observation start", observed.isoformat())
    print("Age at check", checked - observed)
    print("Update minus observation start", updated - observed)


if __name__ == "__main__":
    check()
