"""Build local, tile-free service map from official open data. Run from repo root."""
import csv
from collections import Counter
import hashlib
import io
import json
from pathlib import Path
import zipfile
import shutil



ROOT = Path("data/cache/geo")
REPORT = Path("results/geography")
URL = "https://data.ny.gov/resource/"
SOURCES = {
    "s692-irgq.json": URL+"s692-irgq.json?%24limit=5000",
    "5f5g-n3cz.json": URL+"5f5g-n3cz.json?%24limit=5000",
    "39hk-dx4f.json": URL+"39hk-dx4f.json?%24limit=5000",
    "openspace.json": "https://data.cityofnewyork.us/resource/b7j8-z8a7.geojson?$where=feature_co%20in%20(%272500%27,%272510%27)&$order=source_id&$limit=10000",
    "water.json": "https://data.cityofnewyork.us/resource/pjs3-c3z5.geojson?$order=source_id&$limit=5000",
    "airfields.json": "https://data.cityofnewyork.us/resource/vs44-rznx.geojson?$where=feat_code=%272230%27&$order=source_id&$limit=1000",
    "parks.json": "https://data.cityofnewyork.us/resource/xhvt-s4va.geojson?$limit=10000",
    "streets.json": (
        "https://data.cityofnewyork.us/resource/inkn-q76z.json?$select=the_geom,streetwidth"
        "&$where=boroughcode%20in%20(%271%27,%272%27,%273%27,%274%27)"
        "%20and%20rw_type%20in%20(%271%27,%272%27,%273%27)&$order=objectid&$limit=200000"
    ),
    **{f"roads{state}.zip": f"https://www2.census.gov/geo/tiger/TIGER2024/PRISECROADS/tl_2024_{state}_prisecroads.zip"
       for state in (34, 36)},
    **{f"edge{county}.zip": f"https://www2.census.gov/geo/tiger/TIGER2024/ROADS/tl_2024_{county}_roads.zip"
       for county in (36059, 36119)},
    "counties.zip": "https://www2.census.gov/geo/tiger/GENZ2023/kml/cb_2023_us_county_500k.zip",
    "nta.json": "https://data.cityofnewyork.us/resource/9nt8-h7nd.geojson?$limit=500",
    "bridge.js": "https://unpkg.com/@maplibre/maplibre-gl-leaflet@0.1.3/leaflet-maplibre-gl.js",
    "routes.zip": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip",
    **{f"{lib}.{ext}": f"https://unpkg.com/{lib}@{ver}/dist/{lib}.{ext}"
       for lib,ver in [("leaflet","1.9.4"),("maplibre-gl","5.6.1")] for ext in ["js","css"]}
}
PENN = {"164":"8th Ave", "318":"7th Ave"}
BORO = dict(M="Manhattan", Bk="Brooklyn", Q="Queens", Bx="Bronx", BX="Bronx")


LANDMARKS = {
    "Penn Station": ("164","318"),
    "MSG": ("164","318"),
    "Madison Square Garden": ("164","318"),
    "Moynihan Train Hall": ("164","318"),
    "Oculus": ("624","328"),
    "World Trade Center": ("624","328"),
    "WTC": ("624","328"),
    "Grand Central Terminal": ("610",),
    "Grand Central Madison": ("610",),
    "Times Square": ("611",),
    "Port Authority": ("611",),
    "PABT": ("611",),
    "74th Street": ("616",),
    "Jackson Heights": ("616",),
    "Roosevelt Avenue": ("616",),
    "Barclays Center": ("617",),
    "Atlantic Terminal": ("617",),
    "Bryant Park": ("609",),
    "Union Square": ("602",),
    "Herald Square": ("607",),
    "Yankee Stadium": ("604",),
}


def aliases(row):
    names = row["constituent_station_names"].split("; ")
    names.extend(name for name, ids in LANDMARKS.items() if row["complex_id"] in ids)
    return list(dict.fromkeys(names))


def route(raw):
    return {"5 Peak":"5","SF":"FS","ST":"GS","SR":"H"}.get(raw,raw)


def services(row):
    shuttle = {"M":"GS","Q":"H","Bk":"FS"}.get(row["borough"])
    return [shuttle if r=="S" else r for r in row["daytime_routes"].split()]


def feature(geom, **props):
    from shapely.geometry import mapping
    return dict(type="Feature",properties=props,geometry=mapping(geom))


def surrounding_land(areas, city):
    """Dissolve regional boundaries while retaining NYC's more detailed shoreline."""
    import xml.etree.ElementTree as ET
    from shapely import box, union_all
    from shapely.geometry import Polygon

    extent = box(-76.5, 39.5, -71.3, 42)
    parts = [g for a, g in areas if a["boroname"] == "Staten Island"]
    with zipfile.ZipFile(ROOT/"counties.zip") as archive:
        kml = archive.read("cb_2023_us_county_500k.kml")
    for county in ET.fromstring(kml).iterfind(".//{*}Placemark"):
        code = county.findtext(".//{*}SimpleData[@name='GEOID']")
        if code[:2] not in {"09", "10", "25", "34", "36", "42", "44"}:
            continue
        if code in {"36005", "36047", "36061", "36081", "36085"}:
            continue
        for polygon in county.iterfind(".//{*}Polygon"):
            rings = [[tuple(map(float, xy.split(",")[:2])) for xy in ring.text.split()]
                     for ring in polygon.iterfind(".//{*}coordinates")]
            land = Polygon(rings[0], rings[1:])
            if extent.intersects(land):
                parts.append(land.buffer(0).intersection(extent))
    return feature(union_all(parts).difference(city).simplify(.00025))


def regional_roads(city):
    """Keep through roads outside the detailed NYC street layer, including crossings."""
    import shapefile
    from shapely import box, line_merge, union_all
    from shapely.geometry import shape

    extent = box(-74.85, 40.15, -72.95, 41.35)
    groups = {"S1100": [], "S1200": []}
    for state in (34, 36):
        with shapefile.Reader(str(ROOT/f"roads{state}.zip")) as roads:
            for row in roads.iterShapeRecords(bbox=extent.bounds):
                groups[row.record.MTFCC].append(shape(row.shape))
    # Fade local streets across the Queens and Bronx land borders.
    from shapely import MultiLineString, get_parts
    border = city.simplify(.0001)
    bands = [[] for _ in range(5)]
    for county, bounds in [(36059, (-73.81, 40.55, -73.67, 40.83)),
                           (36119, (-73.95, 40.85, -73.74, 40.95))]:
        with shapefile.Reader(str(ROOT/f"edge{county}.zip")) as roads:
            for row in roads.iterShapeRecords(bbox=bounds):
                if row.record.MTFCC != "S1400":
                    continue
                for line in get_parts(shape(row.shape)):
                    band = int(border.distance(line.centroid)/.005)
                    if band < len(bands):
                        bands[band].append(line.simplify(.00005))
    for i, lines in enumerate(bands):
        yield feature(MultiLineString(lines), fade=1-i/len(bands))
    for code, lines in groups.items():
        # Dissolve duplicate route designations before drawing translucent strokes.
        roads = union_all(lines).intersection(extent).difference(city)
        yield feature(line_merge(roads).simplify(.00008), primary=code == "S1100")


def street_layer(records):
    """Batch nearby segments by width so Leaflet only projects visible groups."""
    if len(records) >= 200000:
        raise ValueError("Street query reached its limit")
    groups = {}
    for row in records:
        wide = float(row.get("streetwidth") or 0) >= 55
        for line in row["the_geom"]["coordinates"]:
            points = [[round(y, 5), round(x, 5)] for x, y in line]
            lat, lon = points[0]
            key = (int(lat * 50), int(lon * 50), wide)
            groups.setdefault(key, []).append(points)
    for (_, _, wide), lines in groups.items():
        ys, xs = zip(*(point for line in lines for point in line))
        south, west = min(ys), min(xs)
        # Interleaved latitude/longitude offsets retain the source's five decimals.
        offsets = [[value for y, x in line for value in
                    (round((y-south)*100000), round((x-west)*100000))] for line in lines]
        yield dict(wide=wide, bounds=[[south, west], [max(ys), max(xs)]], offsets=offsets)


# NYC planimetric feature codes. Vacant land is not necessarily green space.
LAND_TYPES = {"2500":"cemetery", "2510":"recreation", "2640":"wetland",
              "2650":"beach", "2600":"water", "2610":"water", "2630":"water"}


# These are continuous beach/boardwalk sites. Mixed parks like Manhattan
# Beach retain green space outside their mapped shoreline polygons.
BEACH_SITES = {"Q162Group", "B169"}


def landscape(read, city, areas, sites):
    from shapely import prepare, set_precision, union_all, get_parts, MultiLineString
    from shapely.geometry import Point, shape

    groups = {kind: [] for kind in dict.fromkeys(LAND_TYPES.values())}
    prepare(city)
    for file, field in [("openspace.json","feature_co"), ("water.json","feat_code")]:
        for row in read(file)["features"]:
            kind = LAND_TYPES.get(row["properties"][field])
            if not kind:
                continue
            geom = shape(row["geometry"])
            if not city.intersects(geom) or geom.area < 4e-8:
                continue
            groups[kind].append(geom if geom.is_valid else geom.buffer(0))
    groups["beach"].extend(shape(site["geometry"]).buffer(0) for site in sites
                           if site["properties"]["gispropnum"] in BEACH_SITES)
    airports = [g for a,g in areas if a["ntaname"].endswith("Airport")]
    groups["airport"] = airports
    landmarks = {
        "cemetery": {"Green-Wood": (-73.992,40.652), "Woodlawn": (-73.874,40.891)},
        "water": {"Central Park Reservoir": (-73.960,40.785)},
        "airport": {"JFK": (-73.78,40.64), "LaGuardia": (-73.87,40.774)},
    }
    output = []
    for kind, parts in groups.items():
        geom = union_all(parts).intersection(city)
        simple = set_precision(geom.simplify(.00004), .00001)
        polygons = [p for p in get_parts(simple) if p.geom_type=="Polygon"]
        if not polygons:
            raise ValueError(f"Missing landscape category {kind}")
        layer = union_all(polygons)
        for name, xy in landmarks.get(kind, {}).items():
            if not layer.covers(Point(xy)):
                raise ValueError(f"Missing {kind} coverage at {name}")
        output.append(feature(layer,kind=kind))
    pavement = [line for row in read("airfields.json")["features"]
                for line in get_parts(shape(row["geometry"])) if city.intersects(line)]
    output.append(feature(set_precision(MultiLineString(pavement).simplify(.00005),.00001),kind="pavement"))
    return output


def park_level(acres):
    return 10 if acres >= 40 else 12 if acres >= 5 else 14


def park_layer(records):
    """Compact NYC Parks polygons. Areas only determine display priority."""
    from shapely.geometry import shape, mapping
    from shapely import set_precision
    if len(records) >= 10000:
        raise ValueError("Possible truncated parks response")
    output = []
    for record in records:
        props = record["properties"]
        if props["borough"] == "R" or props["gispropnum"] in BEACH_SITES:
            continue
        geom = shape(record["geometry"])
        if not geom.is_valid:
            geom = geom.buffer(0)
        acres = geom.area * 111000 * 84400 / 4047
        if acres < .35:
            continue
        level = park_level(acres)
        simple = set_precision(geom.simplify(.00009 if level==10 else .00004), .00001)
        if simple.is_empty or simple.geom_type not in ("Polygon","MultiPolygon"):
            continue
        shapes = list(simple.geoms) if simple.geom_type=="MultiPolygon" else [simple]
        output.append(dict(level=level,id=props["gispropnum"],
                           rings=[mapping(part)["coordinates"] for part in shapes]))
    if not {"M010","B073","Q099","X092"} <= {p["id"] for p in output}:
        raise ValueError("Missing landmark parks")
    return output


def build():
    from shapely.geometry import shape, Point
    read = lambda file: json.loads((ROOT/file).read_bytes())
    source = read("5f5g-n3cz.json")
    ref = {x["complex_id"]:x for x in source}
    if len(source)!=len(ref):
        raise ValueError("Nonunique MTA IDs")
    with (Path("results/demand/stations.csv")).open() as f:
        stations = [r for r in csv.DictReader(f) if r["mode"]=="subway"]
    areas = [(f["properties"],shape(f["geometry"])) for f in read("nta.json")["features"]]
    with zipfile.ZipFile(ROOT/"routes.zip") as archive:
        palette = {x["route_id"]:[x["route_color"],x["route_text_color"]]
                   for x in csv.DictReader(io.TextIOWrapper(archive.open("routes.txt")))}
    lines = []
    for r in read("s692-irgq.json"):
        if r["service"]=="SIR":
            continue
        k = route(r["service"])
        geom = shape(r["geometry"])
        if geom.is_empty or not geom.is_valid or geom.geom_type!="MultiLineString":
            raise ValueError(k)
        lines.append(feature(geom.simplify(.000035),service=k,color="#"+palette[k][0]))
    points = []
    for station in stations:
        key = station["id"]
        row = ref[key]
        boro = station["borough"]
        if BORO[row["borough"]] != boro:
            raise ValueError(key)
        point = Point(float(row["longitude"]),float(row["latitude"]))
        areas_here = [a["ntaname"] for a,g in areas if a["boroname"]==boro and g.covers(point)]
        area = areas_here[0] if len(areas_here)==1 else ""
        points.append(feature(point,id=key,name=row["stop_name"],borough=boro,area=area,
                              avenue=PENN.get(key,""),routes=services(row)))
    used = {r for f in points for r in f["properties"]["routes"]}
    if used != {f["properties"]["service"] for f in lines} or len(points)!=424:
        raise ValueError(used.symmetric_difference({f["properties"]["service"] for f in lines}))
    if not {i for ids in LANDMARKS.values() for i in ids} <= {r["id"] for r in stations}:
        raise ValueError("Unknown landmark station")
    names = Counter(p["properties"]["name"] for p in points)
    duplicates = [f["properties"] for f in points if names[f["properties"]["name"]]>1]
    physical = read("39hk-dx4f.json")
    locations = Counter((r["name"],r["borough"],r["area"]) for r in duplicates)
    for f in points:
        r = f["properties"]
        shared = locations[(r["name"],r["borough"],r["area"])] > 1
        r["line"] = " / ".join(sorted({x["line"] for x in physical if x["complex_id"] == r["id"]})) if shared else ""
    for p in points:
        site = shape(p["geometry"])
        for service in p["properties"]["routes"]:
            distance = min(shape(f["geometry"]).distance(site) for f in lines
                           if f["properties"]["service"]==service)
            if distance > .004:
                raise ValueError(f"Check mapped service {service} at {site}")
    labels = {(p["name"],p["borough"],p["area"],p["avenue"],tuple(p["routes"])) for p in duplicates}
    if len(labels)!=len(duplicates):
        raise ValueError("Ambiguous labels remain")
    from shapely import union_all
    city = union_all([g for a, g in areas if a["boroname"] != "Staten Island"])
    land = [feature(g.simplify(.0002)) for a,g in areas if a["boroname"]!="Staten Island"]
    REPORT.mkdir(exist_ok=True,parents=True)
    with (REPORT/"duplicates.csv").open("w") as f:
        w = csv.DictWriter(f,fieldnames=list(duplicates[0]),lineterminator="\n")
        w.writeheader()
        for r in sorted(duplicates,key=lambda p:p["name"]):
            w.writerow(dict(r,routes=" ".join(r["routes"])))
    print(len(lines),len(used),len(duplicates),len(set(p["name"] for p in duplicates)))
    print("No area",[f["properties"]["name"] for f in points if not f["properties"]["area"]])
    for f in points:
        p = f["properties"]
        p["aliases"] = aliases(ref[p["id"]])
    sites = read("parks.json")["features"]
    if not BEACH_SITES <= {s["properties"]["gispropnum"] for s in sites}:
        raise ValueError("Missing beach and boardwalk boundaries")
    parks = park_layer(sites)
    print("Park levels",Counter(p["level"] for p in parks))
    return dict(land=land,landscape=landscape(read, city, areas, sites),surroundings=surrounding_land(areas, city),
                regionalRoads=list(regional_roads(city)),streets=list(street_layer(read("streets.json"))),parks=parks,lines=lines,points=points,palette={k:palette[k] for k in sorted(used)})


if __name__=="__main__":
    import argparse
    import requests
    parser=argparse.ArgumentParser()
    parser.add_argument("--reviewed-geography",action="store_true")
    parser.add_argument("--fetch",action="store_true")
    args=parser.parse_args()
    ROOT.mkdir(parents=True,exist_ok=True)
    for name,url in SOURCES.items():
        file=ROOT/name
        if args.fetch and not file.exists():
            response=requests.get(url,timeout=120)
            response.raise_for_status()
            file.write_bytes(response.content)
    hashes = {key:hashlib.sha256((ROOT/key).read_bytes()).hexdigest() for key in SOURCES}
    pinned = REPORT/"sources.json"
    expected = json.loads(pinned.read_text())
    changed = [name for name in hashes if hashes[name] != expected.get(name)]
    if changed and (not args.reviewed_geography or any(k.endswith((".js",".css")) for k in changed)):
        raise ValueError(f"Review changed sources before building: {changed}")
    data=build()
    if changed:
        pinned.write_text(json.dumps(hashes, indent=2)+"\n")
    packed=json.dumps(data,separators=(",",":"),ensure_ascii=False).replace("<",r"\u003c")
    (ROOT/"network.js").write_text("const network="+packed+";")
    for file in ("transit_map.html","geo_compare.html","destinations.js"):
        shutil.copyfile(Path(__file__).with_name(file), ROOT/file)
