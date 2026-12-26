# Engineering benchmarks

Measured December 26, 2026 on macOS arm64 with Python 3.12.4. The [local snapshot](../../DATA.md) contains 39 monthly partitions through March 2, 2026. The [retrospective manifest](../retrospective/manifest.json) identifies the files and model. The [environment](environment.txt) lists the resolved packages from a fresh install. Timings are local observations, sensitive to machine load and caching. Some runs overlapped.

## Incremental refresh

A full refresh and a December update produced identical rows across all 12 months of 2025. The incremental run started with January through November and a November 30 checkpoint. It downloaded October, November and December because the ingestion policy rechecks the previous and checkpoint months. The other nine months required only a source summary.

| Run | Requests | Fare records received | JSON bytes |
|---|---:|---:|---:|
| Full year | 638 | 30,471,753 | 9,573,301,332 |
| December update | 159 | 7,129,503 | 2,231,398,426 |

**76.7% fewer uncompressed JSON bytes in this offline replay.** The benchmark substitutes locally serialized responses for the network at the query boundary. It counts UTF-8 bytes for summary responses and 50,000-row pages, including the final partial pages. It omits HTTP headers, compression, extra API fields and retries. This is workload-specific. It does not verify a historical 70% network reduction.

[Before the fix](before_fix.json), the incremental path fetched all 12 months. A duplicate column name in the Polars validation projection triggered the unreadable-file fallback. [After the fix](ingestion.json), both runs checked saved values against the original partitions and verified the checkpoint. Peak resident memory includes the in-process source emulator. Timings exclude the final equality check.

## Storage and SQL

DuckDB exported all 86,701,326 rows to uncompressed CSV with headers, one partition at a time. Both formats excluded virtual Hive columns. Parquet used 751,983,282 bytes versus 10,277,348,655 bytes for CSV, **92.7% less space**.

| Warm query | Median |
|---|---:|
| January 2025 station-hour totals from CSV | 178.16 ms |
| Same query from one Parquet file | 78.14 ms |
| Same query over the full Hive dataset with year and month predicates | 80.17 ms |
| Full snapshot grouped by borough | 162.43 ms |

All three monthly queries returned identical results for 310,864 station-hours. Each had one warm-up and five timed runs in alternating order. Times include result retrieval and exclude relation setup, CSV schema inference and sorting for result verification. The single-file query ran 2.28× as fast on Parquet in this workload. [Raw trials](storage.json)

## Retrospective inference

Scoring 4,157,302 rows took 2.37 seconds inside predict_proba and 36.68 seconds with model loading, querying and feature preparation. The largest monthly batch held 308,137 rows. Peak process RSS was 942 MiB. This measurement excludes report generation, training and the separate calendar planner. It is a measurement on one snapshot, not a fixed upper memory bound. [Raw results](inference.json)

## Rerun from the project root

Use the [setup instructions](../../README.md#setup). No credentials or live requests are used. The storage and replay benchmarks require the local partitions. The inference benchmark also requires the fitted retrospective bundle. Use a temporary filesystem with room for one CSV month or one year of Parquet. Commands print JSON and leave source partitions unchanged.

    python -m scripts.benchmark_storage
    python -m scripts.benchmark_ingestion
    python -m scripts.benchmark_inference

## Historical source coverage

[Monthly public counts](historical_counts.csv) total **119,213,691 rows** for the [2020–2024 MTA dataset](https://data.ny.gov/resource/wujg-7c2s.json). This supports a description of the source as approximately 120 million rows. It cannot establish that an earlier run fetched them all. The retained, cleaned project snapshot covers January 2023 through March 2, 2026 and has 86,701,326 rows.

The 36 earlier months were counted on December 26, 2026. The other 24 counts come from [the December 25 source comparison](../../source_counts.csv). Each query used count(*) with an inclusive first day and exclusive next month. These are separate requests and may reflect upstream revisions. No original 2020–2022 partitions were recovered.
