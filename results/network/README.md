# Sprint 15A · Private network forecast feed

The December 27, 2026 New York issue covers December 28 through March 27, 2027. The latest complete MTA day was December 16. Of 915,840 local slots across 424 subway complexes, 424 were excluded for the spring clock change and 572 lacked 20 comparable observations. The remaining **914,844 forecasts** include R6 volume, a seasonal reference and nominal 90% prediction limits.

## Run privately

From the repository root, use the pinned dependencies, the [fitted R6 model](../demand/benchmark.md) in data/cache/volume and its [matching calibration table](../intervals/README.md). A different model hash requires a matching calibration run. The refresh needs network access. Keep the model, Parquet and generated issues outside Git.

    python -m scripts.network_forecast
    node scripts/check_network.mjs
    python -m unittest discover -s tests

Each run refreshes the isolated planner cache, reads 364 completed local days, and generates 90 full days starting tomorrow. Tomorrow is lead 1. The first issue had a 12-day gap between cutoff and first target. This convention excludes elapsed hours and keeps leads within the benchmark range. Exclude ambiguous and nonexistent local hours. A missing value never means zero.

Run one writer at a time. The job stages and verifies files before renaming the complete directory and atomically updating latest.json. A same-day retry verifies and retains the original. Checksums for the first archive and manifest survived a second run unchanged. No recurring private scheduler is installed. The public planner has its own independent schedule.

## Dashboard contract

The ignored root is data/prospective/volume-v1. Read latest.json, then the issue directory named by its issue field. Verify the manifest.json hash against sha256. The manifest contains station IDs as strings, display names, boroughs, coordinates, issue and source times, model and calibration hashes, and per-day checksums, sizes and supported counts.

Load one YYYY-MM-DD.json at a time. For station index i in manifest order and New York hour h, read row 24 × i + h. Each row is null or an array in this order.

| Field | Meaning |
|---|---|
| expected | R6 expected entries, one decimal |
| typical | Rolling 52-week same-weekday and hour mean, one decimal |
| lower90, upper90 | Integer endpoints from the volume and day-type calibration |
| support | Number of matching historical observations |
| age_days | Days from the most recent matching observation to the cutoff |

Calculate relative change only for a positive reference. Display coverage and compare the same stations. Never extrapolate missing stations into a citywide total. Calibrated coverage varies by segment, especially on holidays. Entries do not establish train occupancy or service status.

Keep forecast.npz private. It preserves the original float32 values for verification. Subsequent runs score matured observed pairs against the refreshed history and write per-issue files under scores/ without modifying forecasts. They report MAE, reference MAE, WAPE, interval coverage, width and interval score. Outcomes may be revised. Once the first target falls outside the rolling history, retain the last score. Do not pool overlapping issues as independent observations. No outcomes were available at initial issue.

## Measured costs

Single local run with an unchanged warm feed. Wall times exclude Python startup. Gzip sizes estimate compressed transfers and require server compression.

| Stage or resource | Measured |
|---|---:|
| Source check and private planner refresh | 12.00 s |
| Historical grid | 9.08 s |
| Features, model, intervals and numeric checks | 0.56 s |
| Packaging and verification | 3.10 s |
| Full-precision compressed archive | 10,365,158 bytes |
| 90 daily JSON files | 23,116,629 bytes |
| Daily files individually gzipped, combined | 7,537,152 bytes |
| Manifest plus first day gzipped | 97,650 bytes |
| Node JSON parsing across all daily files | 62 ms |

The Node check reads actual files and verifies SHA-256, grid dimensions, bounds and support. Parse time excludes disk, network, validation and rendering. Only JSON is needed for the dashboard. Set an archive retention policy before enabling frequent unattended runs.
