# MTA snapshot · 2026-12-26

This snapshot contains 99,283,346 fare rows across 48 partitions, January 1, 2023 through December 16, 2026 at 23:00 New York time. It covers 428 complex IDs (424 subway, two tram, two Staten Island Railway). [Source manifest](source.json) records the selected fields as Parquet hashes and MTA metadata versions. The [experiment manifest](../retrospective/manifest.json) covers model inputs after validation.

## Where the 1,644,010 rows went

[Monthly comparison](reconciliation.csv) uses the full outer join of timestamp, complex ID, transit mode, payment method and fare class through March 2, 2026 at 23:00. Both inputs have unique keys. Counts match [the earlier audit](../../source_counts.csv) in every month.

| Category | Fare keys |
|---|---:|
| Both snapshots | 85,039,645 |
| Original only | 1,661,681 |
| Fresh only | 17,671 |
| Original cleaned total | 86,701,326 |
| Fresh overlap total | 85,057,316 |
| Fresh rows after overlap | 14,226,030 |

Of the original-only keys, 1,661,656 were Other fares. Of the fresh-only keys, 9,844 were Employee fares. Within matched keys, 7,348,513 had different entries and 1,292,216 had different transfers. These sets overlap, with 8,620,282 distinct keys affected. Metadata changed on 5,758,481 keys. Entries across the entire overlap fell from 3,883,148,692 to 3,826,343,302. We can account for the difference by record. Archived API responses would be needed to separate MTA revisions from historical ingestion errors. We use the fresh extract consistently, without mixing vintages.

## Data quality

- [Monthly audit](quality.csv) found no invalid entries. All 1,191 invalid transfers were negative (minimum −30). The MTA defines transfers as a subset of entries. The original values stay in the source files. Clean partitions mark them unknown and retain all entries. The model does not use transfers.
- [Station coverage](stations.csv) totals 14,511,415 observed station-hours. Across 34,701 reported local hours, 340,613 station-hours were absent (2.29%). Of those, 172,320 fell [before 6 a.m.](by_hour.csv). Missing observations are never imputed as zero. The seven IDs absent throughout February 2025 were in the Rockaways or Broad Channel, consistent with the [MTA service outage](https://www.mta.info/document/150141). This does not explain all gaps.
- Three system-wide gaps coincide with spring clock changes. The feed includes 1,166 fare rows for the nonexistent 2 a.m. hour on March 9, 2025. Modeling excludes nonexistent and ambiguous local hours.
- [Peak station-hours](peaks.csv) include recurring Grand Central afternoon peaks. The maximum was 25,023 entries at 5 p.m. July 15, 2026. We retained high counts because magnitude alone is insufficient evidence of error.

## Reproduce

Use a separate checkout. The source downloader reuses completed files, so start with an empty data/source folder for a new extract. Exact reproduction requires the archived Parquet files. The preparation script checks the MTA dataset versions for this specific snapshot and stops on later revisions. Each source month was checked against its count and latest timestamp before acceptance. Separate API calls cannot guarantee transactional isolation.

    python -m scripts.refresh_snapshot
    python -m scripts.inspect_snapshot
    python -m scripts.prepare_snapshot
    python -m scripts.reconcile /path/to/previous/data/raw
    python -m scripts.coverage
    python -m scripts.audit_data

Only the comparison requires the previous snapshot. See the [project README](../../README.md) for training and rendering. The legacy reports and older notebook outputs describe earlier snapshots.
