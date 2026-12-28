"""Package the latest verified issue as an on-demand, file:// compatible preview."""
from datetime import date
import json
from hashlib import sha256
from pathlib import Path
import shutil

from scripts.network_forecast import ARCHIVE, digest, verify
from src.writer import atomic_file

DEST = Path("data/cache/geo")
SOURCE = Path(__file__).parent


def verified_issue():
    latest = json.loads((ARCHIVE/"latest.json").read_text())
    issue = ARCHIVE/date.fromisoformat(latest["issue"]).isoformat()
    if digest(issue/"manifest.json") != latest["sha256"]:
        raise ValueError("Latest manifest checksum mismatch")
    manifest = verify(issue)
    return issue, manifest, "days-"+latest["sha256"][:16]


def build():
    issue, manifest, prefix = verified_issue()
    for asset in ("network.js","leaflet.js","leaflet.css","maplibre-gl.js","maplibre-gl.css","bridge.js"):
        if not (DEST/asset).exists():
            raise FileNotFoundError("Build scripts.transit_geo first")
    folder = DEST/prefix
    for day, record in manifest["days"].items():
        raw = (issue/f"{day}.json").read_bytes()
        if sha256(raw).hexdigest() != record["sha256"]:
            raise ValueError("Forecast changed during build")
        with atomic_file(folder/f"{day}.js") as tmp:
            tmp.write_text("document.currentScript.payload="+json.dumps(raw.decode())+";")
    for asset in ("destinations.js","demand_map.js","demand_map.css"):
        shutil.copyfile(SOURCE/asset,DEST/asset)
    html = render(dict(manifest, folder=prefix))
    with atomic_file(DEST/"forecast.html") as tmp:
        tmp.write_text(html)
    print((DEST/"forecast.html").resolve())


def render(metadata):
    data = json.dumps(metadata,separators=(",",":")).replace("<",r"\u003c")
    html = (SOURCE/"transit_map.html").read_text()
    html = html.replace("NETWORK STUDY","DEMAND FORECAST").replace("</style>",'''</style>
<link rel="stylesheet" href="demand_map.css">''')
    html = html.replace("</html>",f'<script>const issue={data};</script><script src="demand_map.js"></script></html>')
    return html


if __name__ == "__main__":
    build()
