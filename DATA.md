# Data integrity

The [December 26 snapshot audit](results/snapshot/README.md) covers 99,283,346 source rows and 428 station complex IDs. Use station_complex_id as a string for every join. Names are for display. The animation uses unique names at the browser boundary.

The source files retain negative transfer values. The model input files store those as unknown. Invalid entries still block ingestion. The [previous audit](https://github.com/zhou-ray/mta-congestion/blob/7a1f20f/DATA.md) documents the older 39 partitions. Keep snapshots separate. The legacy model and lookup files are only for historical replay.

## Running from the project root

    python -m unittest discover -s tests
    python -m scripts.audit_data

Both commands are read-only with respect to project data. The audit requires local Parquet. The commands below replace monthly files when they differ from current source counts or timestamps. Preserve any experimental snapshot first. Run one writer at a time.

    python -m scripts.backfill
    python -m scripts.ingest_2025

Backfill defaults to 2023–24. For earlier data use backfill(2020, 2022) from scripts.backfill. The current feed starts in 2025. Both paths check monthly counts, latest timestamp and local fare-key uniqueness. Current ingestion also reloads the checkpoint month and preceding month to capture late edits. For older corrections with unchanged counts and timestamps call backfill(force=True) or ingest_2025(force=True). This trades bandwidth for simpler recovery. No transfer reduction is claimed.

A fare key comprises timestamp, ID, mode, payment method and fare class. Pages are ordered by timestamp and source row ID. Validation rejects short pages, duplicate keys, invalid entries and changes to source count or latest timestamp during a read. That check cannot provide snapshot isolation against simultaneous same-size edits. Each validated partition is replaced atomically before advancing the current-feed checkpoint. A retry can safely repeat completed months. The planner refresh uses a separate cache and shares monthly validation.

## Retrospective classifier

Run `python -m scripts.check_features` to validate the raw-to-feature path without fitting XGBoost. Run `python -m scripts.train` before evaluating or regenerating classifier charts. Training writes a local `data/models/retrospective.pkl` containing the classifier, station data and thresholds together. The new [historical planner](results/planner/README.md) uses annual frequencies and the same threshold definition independently of the classifier. The notebook contains older saved outputs.

The station-level means, standard deviations, maxima, quartiles, metadata and 80th percentile cutoffs use all unambiguous observed station-hours in 2023, before lag filtering. These are fixed for validation in 2024 and evaluation from January 2025. In-sample 2023 statistics summarize that entire training year. The evaluation period has already been inspected and is not a fresh holdout.

The origin is the New York local hour t. Calendar features describe t. Lags use exact elapsed offsets of 1, 24 and 168 hours. Rolling statistics use observed values in [t−24h, t) and [t−168h, t), requiring at least 12 and 84 observations respectively. Missing hours stay missing. Ambiguous or nonexistent local hours are excluded before UTC arithmetic. An origin must have an observed row, valid lags and a target at exactly t+2 elapsed hours at the same station. The target may use a row whose own lags are missing. Only the 40 listed model features enter XGBoost.

Monthly reads overlap to preserve history and targets. Prior splits can provide history, but targets must stay in the origin split. Observed past ridership is assumed available for this retrospective experiment. Actual publication delay and whether an origin has a record are unknown at live prediction time. This is not evidence of operational two-hour performance.

| Split | Eligible origins in the local snapshot |
|---|---:|
| 2023 training | 3,450,061 |
| 2024 validation | 3,534,392 |
| January 2025 through December 16, 2026 | 6,942,535 |

## Planner refresh

Run `python -m scripts.update_planner` from the project root after installing the requirements. Optionally set SOCRATA_APP_TOKEN locally or as an Actions secret. The new command leaves data/raw, the research watermark, XGBoost and the frozen 2025 backtest profile untouched.

- GitHub Actions checks Mondays and Thursdays at 10:17 UTC. Manual runs on development branches exercise the build without publishing. Only main pushes the rendered planner and planner_state.json, requests a Pages build and verifies the live HTML.
- A cold run fetches monthly CSVs covering the rolling window and the most recent observation, even across year boundaries. Later runs reuse the ignored data/cache/planner directory. Source or cache version changes trigger a reload of the latest month and its predecessor. Missing files are downloaded again. Older same-size revisions outside the overlap require a cold rebuild. To rebuild on Actions, remove only the planner-v1 caches.
- The source must be no more than 21 days old, remain stable across the run and never move backward. Row counts, latest timestamp, fare keys, entry values, calendar coverage and station profiles are checked before committing. Inspect the workflow summary for the source date and reference year. On failure inspect the failed step, resolve feed issues and rerun. A failed deployment after a push may leave the live page behind Git until retry.
- Use the latest 364 calendar days through the last completed New York date in the MTA feed. An observation at 23:00 closes that date. Earlier hours leave the latest date out of the profile. Missing observations and ambiguous or nonexistent hours are excluded. Every station × weekday × hour has at most 52 observations. A frequency needs 20. The 2023 cutoffs, same-day ±2 hour comparison and 90-day calendar are unchanged.
- The update job writes the rolling counts to visualizations/planner_state.json. The frozen visualizations/forecast_data.json remains the 2025 control for research and fallback. A failed data check stops publication and preserves the last good page. To render the fixed page offline, run `python -m scripts.generate_forecast_tool --fixed`. Run `python -m scripts.generate_forecast_tool` to restore the saved rolling page without downloading data.

The [decision report](results/adaptive/README.md) compares rolling, smoothed and weighted profiles. The live planner uses unsmoothed observations. A low historical rate does not rule out exceptional demand.
