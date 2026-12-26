# Data integrity

Use station_complex_id as a string for every join. The 428 identifiers include 425 with subway records, two with tram records and two with Staten Island Railway records. Tompkinsville appears under two modes. All IDs appear each year. The original snapshot has 466 names, with 38 renamed IDs. Names are display labels. The browser still expects names at the JSON boundary.

## Local snapshot through March 2, 2026

The December 25 audit covered 39 partitions starting January 2023. The original had 86,701,736 rows. Removing 410 identical full-row repeats from 2023–24 leaves 86,701,326. No fare keys disagreed on ridership or transfers. No invalid counts or out-of-partition timestamps were found. The maximum raw fare count of 21,602 warrants context before outlier filtering.

All 1,157 dates appear. The two system-wide missing hours coincide with spring clock changes in March 2023 and 2024. Across the 27,766 observed local hours, 251,341 of the possible station-hours lack records. Do not assume missing demand is zero. Local timestamps cannot distinguish repeated fall hours.

[Monthly comparison](source_counts.csv) uses count(*) on the two configured MTA endpoints with inclusive month starts and exclusive next-month starts, capped at March 3, 2026. The source reported 85,057,316 rows. Counts differ in every month. This comparison cannot distinguish source revisions from historical ingestion errors. Keep the snapshot separate from later source refreshes. No earlier local partitions were found. A public query returned data from January 2020.

The model and numerical feature values are unchanged. The saved thresholds, lookup and station metadata were rekeyed by exact historical names against the local ID columns. All three cover the same 428 IDs. Display names use the last available observation. Refreshing raw files alone does not refit artifacts. Historical metrics require reevaluation after temporal alignment and feature fitting are corrected.

## Running from the project root

    python -m unittest discover -s tests
    python -m scripts.audit_data

Both commands are read-only with respect to project data. The audit requires local Parquet. The commands below replace monthly files when they differ from current source counts or timestamps. Preserve any experimental snapshot first. Run one writer at a time.

    python -m scripts.backfill
    python -m scripts.ingest_2025

Backfill defaults to 2023–24. For earlier data use backfill(2020, 2022) from scripts.backfill. The current feed starts in 2025. Both paths check monthly counts, latest timestamp and local fare-key uniqueness. Current ingestion also reloads the checkpoint month and preceding month to capture late edits. For older corrections with unchanged counts and timestamps call backfill(force=True) or ingest_2025(force=True). This trades bandwidth for simpler recovery. No transfer reduction is claimed.

A fare key comprises timestamp, ID, mode, payment method and fare class. Pages are ordered by timestamp and source row ID. Validation rejects short pages, duplicate keys, invalid counts and changes to source count or latest timestamp during a read. That check cannot provide snapshot isolation against simultaneous same-size edits. Each validated partition is replaced atomically before advancing the current-feed checkpoint. A retry can safely repeat completed months. Weekly forecast publication does not invoke these commands.
