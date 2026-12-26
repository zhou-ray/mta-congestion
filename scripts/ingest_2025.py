from datetime import date, datetime, timedelta

from src.config import CURRENT_URL
from src.fetcher import query, sync


def ingest_2025(start_date="2025-01-01", *, force=False):
    row, = query(CURRENT_URL, **{"$select": "transit_timestamp", "$limit": 1,
                                 "$order": "transit_timestamp DESC"})
    latest = datetime.fromisoformat(row["transit_timestamp"]).date()
    end = (latest.replace(day=1) + timedelta(days=32)).replace(day=1)
    sync(CURRENT_URL, date.fromisoformat(start_date), end, incremental=True, force=force)


if __name__ == "__main__":
    ingest_2025()
