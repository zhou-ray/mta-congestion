"""Build a self-contained static site in ignored storage. No deployment credentials."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts import transit_geo as geo
from scripts.build_demand_map import SOURCE, render, verified_issue
from scripts.network_forecast import digest

STAGING = Path("data/cache/dashboard-releases")
APP = ("destinations.js", "demand_map.js", "demand_map.css", "dashboard-notices.txt")
LIBS = ("leaflet.js", "leaflet.css", "maplibre-gl.js", "maplibre-gl.css", "bridge.js")


def assets():
    pins = json.loads((geo.REPORT/"sources.json").read_text())
    for name in geo.SOURCES:
        if digest(geo.ROOT/name) != pins[name]:
            raise ValueError(f"Unreviewed geography input: {name}")
    # Generate from reviewed sources, never ship arbitrary cached JavaScript.
    network = json.dumps(geo.build(), separators=(",", ":"), ensure_ascii=False)
    files = {"network.js": ("const network="+network.replace("<", r"\u003c")+";").encode()}
    for name in LIBS:
        files[name] = (geo.ROOT/name).read_bytes()
        if sha256(files[name]).hexdigest() != pins[name]:
            raise ValueError(f"Library changed: {name}")
    files.update({name: (SOURCE/name).read_bytes() for name in APP})
    return files


def stage(root=STAGING):
    issue, manifest, prefix = verified_issue()
    metadata = dict(transport="json", folder=prefix, timezone=manifest["timezone"],
                    issued=manifest["issued"], cutoff=manifest["cutoff"],
                    stations=[{"id": s["id"]} for s in manifest["stations"]],
                    days={d: {"sha256": r["sha256"]} for d, r in manifest["days"].items()})
    html = render(metadata)
    html = html.replace("NYC Subway Demand · Geography preview", "NYC Subway Demand · Forecast")
    html = html.replace("</header>", '<a id="credits" hidden href="dashboard-notices.txt">Software notices</a></header>')
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root) as scratch:
        site = Path(scratch)/"site"
        (site/prefix).mkdir(parents=True)
        for name, raw in assets().items():
            versioned = sha256(raw).hexdigest()[:16]+"-"+name
            html = html.replace('"'+name+'"', '"'+versioned+'"')
            (site/versioned).write_bytes(raw)
        for day, record in metadata["days"].items():
            raw = (issue/f"{day}.json").read_bytes()
            if sha256(raw).hexdigest() != record["sha256"]:
                raise ValueError(f"Day changed during packaging: {day}")
            (site/prefix/f"{day}.json").write_bytes(raw)
        (site/"index.html").write_text(html)
        release = root/digest(site/"index.html")[:16]
        if release.exists():
            if inventory(release) != inventory(site):
                raise ValueError("Stored release differs from verified build")
        else:
            site.rename(release)
    return release


def inventory(site):
    return {p.relative_to(site): digest(p) for p in site.rglob("*") if p.is_file()}


if __name__ == "__main__":
    print(stage().resolve())
