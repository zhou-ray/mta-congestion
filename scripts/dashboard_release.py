"""Install verified dashboard files locally, or compare them with GitHub Pages."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import re

from scripts.stage_dashboard import APP, LIBS, inventory, stage
from src.writer import atomic_file

PUBLIC = Path("dashboard")
BASE = "https://zhou-ray.github.io/mta-congestion/"


def check(site, *, strict=True):
    """Limit the release to browser assets and the current 90 daily grids."""
    html = (site/"index.html").read_text()
    info = json.loads(html.split("const issue=", 1)[1].split(";</script>", 1)[0])
    if (set(info) != {"transport","folder","timezone","issued","cutoff","stations","days"}
            or info["transport"] != "json" or len(info["days"]) != 90
            or len(info["stations"]) != 424
            or not all(set(s) == {"id"} for s in info["stations"])
            or not re.fullmatch(r"days-[0-9a-f]{16}", info["folder"])):
        raise ValueError("Unexpected public forecast metadata")
    files = inventory(site)
    expected = {Path("index.html")}
    for name in (*APP, *LIBS, "network.js"):
        version = re.search(r'"([0-9a-f]{16})-' + re.escape(name) + '"', html)
        if not version:
            raise ValueError(f"Missing asset reference: {name}")
        path = Path(version[1]+"-"+name)
        if not files.get(path, "").startswith(version[1]):
            raise ValueError(f"Asset checksum mismatch: {path}")
        expected.add(path)
    for day, record in info["days"].items():
        path = Path(info["folder"])/(day+".json")
        if (not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) or set(record) != {"sha256"}
                or files.get(path) != record["sha256"]):
            raise ValueError(f"Invalid forecast day: {day}")
        expected.add(path)
    if (strict and set(files) != expected) or any(p.is_symlink() for p in site.rglob("*")):
        raise ValueError("Unexpected files in dashboard release")
    return {path: files[path] for path in expected}


def install(site, dest=PUBLIC):
    files = check(site)
    # Leave previous immutable files available for tabs that still use the old index.
    for path in sorted(files, key=lambda p: p.name == "index.html"):
        target = dest/path
        if dest.is_symlink() or target.parent.is_symlink() or target.is_symlink():
            raise ValueError(f"Unexpected symlink: {target}")
        raw = (site/path).read_bytes()
        if sha256(raw).hexdigest() != files[path]:
            raise ValueError(f"Release changed: {path}")
        if target.exists():
            if target.read_bytes() == raw:
                continue
            if path.name != "index.html":
                raise ValueError(f"Refusing to replace immutable asset: {path}")
        with atomic_file(target) as tmp:
            tmp.write_bytes(raw)
    print(f"Prepared {len(files)} dashboard files locally. No push performed.")


def verify_live(site=PUBLIC):
    import requests
    # After later releases only verify the active version and its referenced files.
    files = check(site, strict=False)
    urls = {"dashboard/"+p.as_posix(): h for p,h in files.items()}
    for name in ("index.html","visualizations/forecast.html"):
        urls[name] = sha256(Path(name).read_bytes()).hexdigest()

    def compare(name):
        url = BASE+("dashboard/" if name == "dashboard/index.html" else name)
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        if sha256(response.content).hexdigest() != urls[name]:
            raise ValueError(f"Live content differs: {url}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(compare, urls))
    print(f"Verified {len(files)} dashboard files, the landing page and the planner.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "verify-live"])
    args = parser.parse_args()
    if args.action == "prepare":
        install(stage())
    else:
        verify_live()
