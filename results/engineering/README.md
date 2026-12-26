# Engineering benchmarks

The [December 26 extract](../snapshot/README.md) contains 99,283,346 rows. Local timings depend on hardware, caching and concurrent work. Several experiments ran concurrently on macOS arm64 with Python 3.12.

## Incremental refresh

The [offline ingestion replay](ingestion.json) compared a full 2025 reload with adding December to January–November and rechecking October and November. Both produced identical monthly files by row values. The incremental path used 155 requests versus 628, with 76.9% fewer simulated uncompressed JSON bytes. Counts include locally serialized summaries and 50,000-row pages. Actual HTTP compression, headers and feed-specific fields can change wire traffic.

## Storage and SQL

[Parquet storage](storage.json) was 861,415,658 bytes versus 11,693,579,930 for uncompressed CSV, a 92.6% reduction. January 2025 aggregation returned the same 310,078 station-hours from both formats. Median runtimes over five warm runs were 79 ms for Parquet and 176 ms for CSV.

## Retrospective inference

The [batch benchmark](inference.json) scored 6,942,535 origins with up to 306,387 in a batch. Model prediction took 4.24 seconds and the pipeline took 68.01 seconds with 924 MiB peak RSS. Training has a separate [memory measurement](../retrospective/train.json).

## Rerun from the project root

Use the [setup instructions](../../README.md#run-locally). No credentials or live requests are used. The storage and replay benchmarks require the local partitions. The inference benchmark also requires the fitted retrospective bundle. Use a temporary filesystem with room for one CSV month or one year of Parquet. Commands print JSON and leave source partitions unchanged.

    python -m scripts.benchmark_storage
    python -m scripts.benchmark_ingestion
    python -m scripts.benchmark_inference

## Historical source coverage

[Monthly public counts](historical_counts.csv) total **119,213,691 rows** for the [2020–2024 MTA dataset](https://data.ny.gov/resource/wujg-7c2s.json). This supports a description of the source as approximately 120 million rows. It cannot establish that an earlier run fetched them all. The previous cleaned project snapshot covers January 2023 through March 2, 2026 and has 86,701,326 rows.

The 36 earlier months were counted on December 26, 2026. The other 24 counts come from [the December 25 source comparison](../../source_counts.csv). Each query used count(*) with an inclusive first day and exclusive next month. These are separate requests and may reflect upstream revisions. No original 2020–2022 partitions were recovered.
