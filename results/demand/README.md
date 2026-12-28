# Sprint 12B · Demand readiness

Follow-up · [Sprint 13 regression results](benchmark.md)

**Proceed to seasonal baselines for reported station entries. Defer system totals.** Only 12,713 of 34,696 eligible hours (36.6%) have records for every subway complex. Even complete station coverage cannot prove that every fare component was reported.

## What the snapshot supports

The [pinned extract](../snapshot/README.md) runs from January 1, 2023 through December 16, 2026. The 48 monthly partitions contain 99,283,346 fare records summing to 4,894,252,947 entries before local clock filtering. The minimum reported fare count was one. No null, negative, nonfinite or fractional entry counts were found. The source spans two feeds across the 2024–25 boundary. Earlier reconciliation found revisions even on matching keys. Use one vintage throughout.

| Population | Eligible station-hours | Observed | Missing | Explicit zeros |
|---|---:|---:|---:|---:|
| 428 IDs across all modes | 14,849,888 | 14,509,446 | 340,442 | 0 |
| 424 subway complexes | 14,711,104 | 14,381,217 | 329,887 | 0 |

The earlier audit counted hours present in the source. Here the denominator is a local calendar excluding both kinds of daylight-saving transition. The other four IDs represent two tram and two Staten Island Railway stops. Keep them in historical classification reports and exclude them from the new subway benchmark.

[Coverage by year and time](coverage.csv) shows 4.41% missing subway slots from midnight through 05:59 versus 1.52% from 06:00 onward. Missingness varies with time and location. A missing cell could reflect low demand, a closure or reporting issues. Zero filling would invent labels. Observed-only error may underrepresent quiet hours.

| Subway period | Missing slots | 99th percentile entries | Maximum |
|---|---:|---:|---:|
| 2023 | 83,274 | 2,990 | 20,055 |
| 2024 | 85,033 | 3,182 | 21,336 |
| 2025 | 95,812 | 3,359 | 23,579 |
| 2026 through Dec 16 | 65,768 | 3,466 | 25,023 |

Retain extremes including the [Grand Central peak](../snapshot/peaks.csv). Compare matched calendar periods and station sets before making growth claims. The 2026 year is incomplete.

Across all modes, [1,916 runs of at least 24 missing eligible slots](gaps.csv) affected 221 IDs. The longest covered 2,908 slots at Beach 105 St in early 2025. The Rockaways cluster overlaps a [documented service outage](../snapshot/README.md#data-quality). Gap boundaries do not establish closure times. No complete service history was joined.

All [428 map records](stations.csv) matched a unique ID, consistent borough and source coordinates within 0.000001 degrees inside a broad NYC bounding box. No pairs shared identical coordinates. This checks internal consistency only. It does not verify entrance locations or walking distances.

## Reuse and boundaries

The reviewed main revision is dabe80c. The private planner preview at 94d86ea on feat/sprint-12-planner adds its own template, generator, test and README changes. Keep that branch separate. No public forecast or deployment changes are required.

| Location | Responsibility and next change |
|---|---|
| src/ | Keep acquisition, validation, Parquet and DuckDB access. Consolidate the overlapping station-hour sums from src/query.py and scripts/forecast.py behind a tested shared reader before adding another implementation. Preserve existing time semantics for legacy callers. |
| scripts/ | Keep command entry points. Reuse forecast.observations and operational.issues. Extract the shared grid construction from adaptive.prepare and shadow_refresh.history when implementing baselines. Remove the classification threshold dependency from the volume reader. |
| results/demand/ | Version the [benchmark protocol](protocol.md), aggregate results and selection records. Keep existing classification reports intact. |
| data/ | Keep raw, caches, fitted models and prospective arrays private. Current shadow captures evaluate probabilities only. |
| visualizations/ | Keep generated public assets separate from sources. Reuse Leaflet, station IDs, filters and OpenStreetMap attribution from generate_map.py. Adapt playback controls from generate_animation.py, replacing name joins with IDs. |

The map currently displays historical high-demand shares, drift and classifier AUC. Playback covers a 2025 weekday profile and October 6–12, 2025. Both depend on external web assets. Neither is a forward volume forecast.

## First dashboard release

Show a New York date and hour, network map, borough filter and ranked station list. Switch between expected entries and deviation from R1. Clicking a marker opens an hourly comparison with the reference. Show issue time, source cutoff, horizon, supported station count and unavailable states. Keep a usable table if tiles fail. Display only matched-station subtotals with coverage. Defer interval layers until calibrated. Do not describe station entries as train occupancy or predicted deviations as observed anomalies.

Start with Sprint 13A validation baselines, then 13B regression comparison, 14 interval validation, 15A versioned forecast files and 15B dashboard. Keep the existing static deployment until measured payload or runtime limits require a change.

## Reproduction

Run from the project root with the pinned Parquet and model bundle available. The audit verifies both hashes, reads one year of labels at a time and rewrites only the three summary CSVs here.

    python -m scripts.audit_demand
    python -m unittest discover -s tests
