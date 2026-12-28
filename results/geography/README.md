# Sprint 15B.0 · Subway geography

Open data/cache/geo/transit_map.html after the local build. The preview uses local boundaries, Leaflet canvas layers and route bullets. It needs no key, external tiles or running server after generation. It has no street labels, trip planning, forecast overlay or live service changes. Coincident services can obscure one another until filtered.

## Park landmarks

The local map uses [NYC Parks Functional Parkland](https://data.cityofnewyork.us/d/xhvt-s4va) for orientation. These are simplified park boundaries, not a survey of vegetation or public access. The four subway boroughs include 1,197 green park features in the pinned snapshot. Small sites under roughly 0.35 acres are omitted. Approximate area determines display priority only.

The citywide view includes 68 large properties. Zoom 12 adds 166 mid-sized properties and hides the borough names. Zoom 14 adds another 963 smaller properties. Park names are hidden at every zoom. All park layers are noninteractive and remain below subway markers. The renderer comparison below predates this layer.

## Additional land and water features

Both map modes use NYC planimetric [open spaces](https://data.cityofnewyork.us/d/b7j8-z8a7), [hydrography](https://data.cityofnewyork.us/d/pjs3-c3z5) and [airport pavement edges](https://data.cityofnewyork.us/d/vs44-rznx). Rockaway and Coney Island beach and boardwalk properties use sand throughout their land boundaries. Mixed sites such as Manhattan Beach Park retain green outside the mapped beach. Deeper green denotes cemeteries, pale green denotes recreation areas, and teal and sand indicate wetlands and beaches. Water includes reservoirs, ponds and streams. Airport backgrounds follow approximate NYC planning areas. The build checks coverage at Green-Wood, Woodlawn, the Central Park reservoir, JFK and LaGuardia. Vacant lots are excluded. Simplification and a roughly 375 square meter cutoff for open space and water keep the local map compact.

## Identity checks

All 424 subway IDs joined to [MTA complexes](https://data.ny.gov/d/5f5g-n3cz) with matching boroughs. Retain string IDs as forecast keys. [53 repeated names](duplicates.csv) cover 132 complexes. Show borough and approximate area, then the [MTA line](https://data.ny.gov/d/39hk-dx4f) where needed. Use routes as a final distinction. [NYC 2020 statistical areas](https://data.cityofnewyork.us/d/9nt8-h7nd) are approximate location hints. Marble Hill–225 St has no same-borough polygon match and falls back to borough and service. Complex coordinates may be offset from individual platforms.

Each MTA complex ID remains an independent forecast. Two curated destination views group Penn Station (318 and 164) and World Trade Center / Oculus (624 and 328). They are display groups, with no implication of a free transfer. A WTC total includes the entire Chambers St / WTC / Park Place / Cortlandt St complex. It cannot isolate Oculus entrances.

A destination replaces both member markers below zoom 14 when both members match and no route filter is active. Expand the result or zoom in to inspect individual stations. Up to three comparison pins are retained within the map session. Rector Street, Wall Street and 86th Street remain separate results. No grouping is inferred from names or proximity.

Search uses MTA constituent names and landmark aliases. Port Authority and Times Square lead to complex 611. MSG finds Penn Station. Destination totals for the [private forecast layer](../network/README.md#sprint-15b1--private-map) require both member observations, sum expected and typical entries separately and recompute percentage change. No aggregate prediction interval is supplied. Use the original station grid for network totals regardless of pin selection.

## Renderer decision

Both engines drew identical input layers in local headless Chrome. Leaflet 1.9.4 JS and CSS total 162,358 uncompressed bytes versus 1,008,730 for MapLibre GL JS 5.6.1. Both use the same 587,392-byte local network.js. Across three loads the Leaflet canvas startup probe took 16–24 ms versus 357–380 ms for MapLibre. The probes measure from library load to two animation frames after layer addition for Leaflet or first idle for MapLibre. These are different readiness signals, unsuitable for comparing frame rates or general browser performance. Prefer Leaflet for the smaller bundle, existing project integration and lack of WebGL dependency. Revisit if route offsets or vector street tiles become necessary.

## Local build

Run from the root with project dependencies. Shapely is optional for this build and isolated from the prediction workflow.

    python -m pip install --no-deps --target data/cache/geo/lib shapely==2.1.2 pyshp==2.3.1
    PYTHONPATH=data/cache/geo/lib python -m scripts.transit_geo --fetch
    python -m unittest discover -s tests

The builder reuses cached inputs. For refreshed sources use a separate checkout. Compare [hashes](sources.json) and inspect any differences. After reviewing changed data, rerun with --reviewed-geography to update the hashes and audit. Library changes always require independent review. Raw files, dependencies and generated previews stay in the ignored cache. For renderer checks open geo_compare.html and geo_compare.html#gl in separate tabs. Reload after changing the fragment. The document title reports the local startup probe.

### Street context

The offline map uses [NYC Street Centerline](https://data.cityofnewyork.us/d/inkn-q76z) for the four subway boroughs. All streets render at every map zoom. Local canvas tiles preserve fractional pixel positions and gradually reduce stroke width and opacity at smaller scales. Roads with reported width of at least 55 feet use a heavier stroke. Width is a visual heuristic. Rebuild network.js with the updated template to include the street groups.

### Optional online comparison

Run `python -m scripts.transit_geo --fetch` and rebuild the forecast to install the pinned Leaflet bridge. The default view stays local. **Online streets** requests the [OpenFreeMap](https://openfreemap.org/) Positron style, fonts and tiles for the visible area using MapLibre GL JS and WebGL 2. No account or key is needed. The provider can see the requested map area. Remote data and styling can change independently of the pinned offline snapshot.

Compare the two views at the same zoom using **Offline streets**. Check street names near Bryant Park, the reservoir in Central Park, route filtering and station selection. Cancel during loading or disconnect to check local fallback. A failed request or a 15-second initial timeout restores local geography.

### Surrounding land

The map uses NYC planning boundaries for Staten Island and [2023 Census cartographic county boundaries](https://www.census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.2023.html) at 1:500,000 for neighboring land. The build dissolves county borders and clips the result to a regional rectangle. The shoreline is approximate. Both basemaps show [2024 Census primary and secondary roads](https://www2.census.gov/geo/tiger/TIGER2024/PRISECROADS/) in neighboring parts of New York and New Jersey, with lighter strokes. [Local roads](https://www2.census.gov/geo/tiger/TIGER2024/ROADS/) fade over a narrow strip in Nassau and Westchester. It adds no stations or forecast coverage.
