"""Install verified dashboard files locally, or compare them with GitHub Pages."""
import argparse
from scripts.performance import page
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import re

import shutil
from zipfile import ZipFile, ZIP_DEFLATED

APP = ("destinations.js", "demand_map.js", "demand_map.css", "dashboard-notices.txt")
LIBS = ("leaflet.js", "leaflet.css", "maplibre-gl.js", "maplibre-gl.css", "bridge.js")
CONFIG = Path("results/network/pages.json")


def inventory(site):
    return {p.relative_to(site): sha256(p.read_bytes()).hexdigest()
            for p in site.rglob("*") if p.is_file()}

PUBLIC = Path("data/cache/pages/dashboard")
BASE = "https://zhou-ray.github.io/mta-congestion/"


def check(site):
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
    if set(files) != expected or any(p.is_symlink() for p in site.rglob("*")):
        raise ValueError("Unexpected files in dashboard release")
    return {path: files[path] for path in expected}


def package(site, target):
    files = check(site)
    with ZipFile(target, "x", compression=ZIP_DEFLATED) as archive:
        for path in sorted(files):
            archive.writestr(path.as_posix(), (site/path).read_bytes())
    print("Bundle SHA-256", sha256(target.read_bytes()).hexdigest())


def assemble(bundle, dest, expected):
    """Build only in a fresh directory. A failed build cannot replace live Pages."""
    if sha256(bundle.read_bytes()).hexdigest() != expected:
        raise ValueError("Unapproved release checksum")
    dest.mkdir(parents=True, exist_ok=False)
    with ZipFile(bundle) as archive:
        archive.extractall(dest/"dashboard")
    check(dest/"dashboard")
    (dest/"performance").mkdir()
    (dest/"performance/index.html").write_bytes(page())
    shutil.copyfile("index.html", dest/"index.html")
    shutil.copytree("visualizations", dest/"visualizations", ignore=shutil.ignore_patterns(".*"))
    print("Validated dashboard and copied existing planner and visualizations")


def verify_live(site=PUBLIC):
    import requests
    files = check(site)
    urls = {"dashboard/"+p.as_posix(): h for p,h in files.items()}
    for name in ("index.html","visualizations/forecast.html"):
        urls[name] = sha256(Path(name).read_bytes()).hexdigest()

    urls["performance/"] = sha256(page()).hexdigest()

    def compare(name):
        url = BASE+("dashboard/" if name == "dashboard/index.html" else name)
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        if sha256(response.content).hexdigest() != urls[name]:
            raise ValueError(f"Live content differs: {url}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(compare, urls))
    print(f"Verified {len(files)} dashboard files, the landing page, performance page and planner.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["package", "assemble", "verify-live"])
    parser.add_argument("--bundle", type=Path, default=Path("data/cache/dashboard.zip"))
    parser.add_argument("--site", type=Path, default=PUBLIC.parent)
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    if args.action == "package":
        from scripts.stage_dashboard import stage
        package(stage(), args.bundle)
    elif args.action == "assemble":
        assemble(args.bundle, args.site, config["sha256"])
    else:
        verify_live(args.site/"dashboard")
