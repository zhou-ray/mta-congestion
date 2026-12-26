# Data integrity

Use station_complex_id as a string for every join. The 428 identifiers include 425 with subway records, two with tram records and two with Staten Island Railway records. Tompkinsville appears under two modes. All IDs appear each year. The original snapshot has 466 names, with 38 renamed IDs. Names are display labels. The browser still expects names at the JSON boundary.

## Local snapshot through March 2, 2026

The December 25 audit covered 39 partitions starting January 2023. The original had 86,701,736 rows. Removing 410 identical full-row repeats from 2023–24 leaves 86,701,326. No fare keys disagreed on ridership or transfers. No invalid counts or out-of-partition timestamps were found. The maximum raw fare count of 21,602 warrants context before outlier filtering.

All 1,157 dates appear. The two system-wide missing hours coincide with spring clock changes in March 2023 and 2024. Across the 27,766 observed local hours, 251,341 of the possible station-hours lack records. Do not assume missing demand is zero. Local timestamps cannot distinguish repeated fall hours.

[Monthly comparison](source_counts.csv) uses count(*) on the two configured MTA endpoints with inclusive month starts and exclusive next-month starts, capped at March 3, 2026. The source reported 85,057,316 rows. Counts differ in every month. This comparison cannot distinguish source revisions from historical ingestion errors. Keep the snapshot separate from later source refreshes. No earlier local partitions were found. A public query returned data from January 2020.

The legacy model and numerical feature values remain available for replay. The saved thresholds, lookup and station metadata were rekeyed by exact historical names against the local ID columns. All three cover the same 428 IDs. Display names use the last available observation. Refreshing raw files alone does not refit artifacts. See the [corrected evaluation and legacy replays](results/retrospective/README.md).

## Running from the project root

    python -m unittest discover -s tests
    python -m scripts.audit_data

Both commands are read-only with respect to project data. The audit requires local Parquet. The commands below replace monthly files when they differ from current source counts or timestamps. Preserve any experimental snapshot first. Run one writer at a time.

    python -m scripts.backfill
    python -m scripts.ingest_2025

Backfill defaults to 2023–24. For earlier data use backfill(2020, 2022) from scripts.backfill. The current feed starts in 2025. Both paths check monthly counts, latest timestamp and local fare-key uniqueness. Current ingestion also reloads the checkpoint month and preceding month to capture late edits. For older corrections with unchanged counts and timestamps call backfill(force=True) or ingest_2025(force=True). This trades bandwidth for simpler recovery. No transfer reduction is claimed.

A fare key comprises timestamp, ID, mode, payment method and fare class. Pages are ordered by timestamp and source row ID. Validation rejects short pages, duplicate keys, invalid counts and changes to source count or latest timestamp during a read. That check cannot provide snapshot isolation against simultaneous same-size edits. Each validated partition is replaced atomically before advancing the current-feed checkpoint. A retry can safely repeat completed months. Weekly calendar publication does not invoke these commands.

## Retrospective classifier

Run `python -m scripts.check_features` to validate the raw-to-feature path without fitting XGBoost. Run `python -m scripts.train` before evaluating or regenerating classifier charts. Training writes a local `data/models/retrospective.pkl` containing the classifier, station data and thresholds together. The new [historical planner](results/planner/README.md) uses annual frequencies and the same threshold definition independently of the classifier. The notebook's saved outputs and published charts predate these changes.

The station-level means, standard deviations, maxima, quartiles, metadata and 80th percentile cutoffs use all unambiguous observed station-hours in 2023, before lag filtering. These are fixed for validation in 2024 and evaluation from January 2025. In-sample 2023 statistics summarize that entire training year. The evaluation period has already been inspected and is not a fresh holdout.

The origin is the New York local hour t. Calendar features describe t. Lags use exact elapsed offsets of 1, 24 and 168 hours. Rolling statistics use observed values in [t−24h, t) and [t−168h, t), requiring at least 12 and 84 observations respectively. Missing hours stay missing. Ambiguous or nonexistent local hours are excluded before UTC arithmetic. An origin must have an observed row, valid lags and a target at exactly t+2 elapsed hours at the same station. The target may use a row whose own lags are missing. Only the 40 listed model features enter XGBoost.

Monthly reads overlap to preserve history and targets. Prior splits can provide history, but targets must stay in the origin split. Observed past ridership is assumed available for this retrospective experiment. Actual publication delay and whether an origin has a record are unknown at live prediction time. This is not evidence of operational two-hour performance.

| Split | Eligible origins in the local snapshot |
|---|---:|
| 2023 training | 3,470,517 |
| 2024 validation | 3,559,132 |
| January 2025 through March 2, 2026 | 4,157,302 |
