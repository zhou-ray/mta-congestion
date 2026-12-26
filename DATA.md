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

A fare key comprises timestamp, ID, mode, payment method and fare class. Pages are ordered by timestamp and source row ID. Validation rejects short pages, duplicate keys, invalid entries and changes to source count or latest timestamp during a read. That check cannot provide snapshot isolation against simultaneous same-size edits. Each validated partition is replaced atomically before advancing the current-feed checkpoint. A retry can safely repeat completed months. Weekly calendar publication does not invoke these commands.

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
