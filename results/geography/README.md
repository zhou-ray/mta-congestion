# Sprint 15B.0 · Subway geography

Open data/cache/geo/transit_map.html after the local build. The preview uses local boundaries, Leaflet canvas layers and route bullets. It needs no key, external tiles or running server after generation. It has no street labels, trip planning, forecast overlay or live service changes. Coincident services can obscure one another until filtered.

## Identity checks

All 424 subway IDs joined to [MTA complexes](https://data.ny.gov/d/5f5g-n3cz) with matching boroughs. Retain string IDs as forecast keys. [53 repeated names](duplicates.csv) cover 132 complexes. Show borough and approximate area, then the [MTA line](https://data.ny.gov/d/39hk-dx4f) where needed. Use routes as a final distinction. [NYC 2020 statistical areas](https://data.cityofnewyork.us/d/9nt8-h7nd) are approximate location hints. Marble Hill–225 St has no same-borough polygon match and falls back to borough and service. Complex coordinates may be offset from individual platforms.

The only curated destination group is Penn Station. Complex 318 serves 7th Avenue and 164 serves 8th Avenue. The group focuses both markers while keeping them independent. Never merge by proximity or matching text.

The [MTA service geometries](https://data.ny.gov/d/s692-irgq) yielded 28 subway features after excluding SIR. Keep all A and C branches and the peak 5 geometry. Map SF, ST and SR to Franklin Avenue, 42 Street and Rockaway Park shuttles respectively. Use [MTA GTFS](https://www.mta.info/developers) routes.txt background and text colors for 25 service keys. Daytime route membership is independent of the line drawing. The build checks every station-service combination has geometry within 0.004 degrees, a broad consistency check. The display simplifies paths by 0.000035 degrees.

## Renderer decision

Both engines drew identical input layers in local headless Chrome. Leaflet 1.9.4 JS and CSS total 162,358 uncompressed bytes versus 1,008,730 for MapLibre GL JS 5.6.1. Both use the same 587,392-byte local network.js. Across three loads the Leaflet canvas startup probe took 16–24 ms versus 357–380 ms for MapLibre. The probes measure from library load to two animation frames after layer addition for Leaflet or first idle for MapLibre. These are different readiness signals, unsuitable for comparing frame rates or general browser performance. Prefer Leaflet for the smaller bundle, existing project integration and lack of WebGL dependency. Revisit if route offsets or vector street tiles become necessary.

## Local build

Run from the root with project dependencies. Shapely is optional for this build and isolated from the prediction workflow.

    python -m pip install --no-deps --target data/cache/geo/lib shapely==2.1.2
    PYTHONPATH=data/cache/geo/lib python -m scripts.transit_geo --fetch
    python -m unittest discover -s tests

The builder reuses cached inputs. For refreshed sources use a separate checkout. Compare [hashes](sources.json) and inspect any differences. After reviewing changed data, rerun with --reviewed-geography to update the hashes and audit. Library changes always require independent review. Raw files, dependencies and generated previews stay in the ignored cache. For renderer checks open geo_compare.html and geo_compare.html#gl in separate tabs. Reload after changing the fragment. The document title reports the local startup probe.
