from datetime import date

from src.config import HISTORICAL_URL
from src.fetcher import sync


def backfill(start_year=2023, end_year=2024, *, force=False):
    sync(HISTORICAL_URL, date(start_year, 1, 1), date(end_year + 1, 1, 1), force=force)


if __name__ == "__main__":
    backfill()
