"""Commit complete files on the destination filesystem, never append raw rows."""
import json
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.config import CACHE_PATH, RAW_DATA_PATH


def partition_path(month):
    return Path(RAW_DATA_PATH) / f"year={month.year}" / f"month={month.month}" / "data.parquet"


@contextmanager
def atomic_file(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
    try:
        yield temp
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def get_watermark():
    path = Path(CACHE_PATH) / "watermark.json"
    return json.loads(path.read_text())["last_timestamp"] if path.exists() else None


def set_watermark(timestamp):
    with atomic_file(Path(CACHE_PATH) / "watermark.json") as temp:
        temp.write_text(json.dumps({"last_timestamp": timestamp.isoformat()}))
