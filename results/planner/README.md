# Planning with delayed ridership data

The [MTA catalog](https://data.ny.gov/Transportation/MTA-Subway-Hourly-Ridership-Beginning-2025/5wq4-mkjj) lists a weekly posting frequency. At 06:22 UTC on December 26, 2026, the [latest hour](https://data.ny.gov/resource/5wq4-mkjj.json?$select=transit_timestamp&$order=transit_timestamp%20DESC&$limit=1) was December 16 at 23:00 New York time. The [row update metadata](https://data.ny.gov/api/views/5wq4-mkjj.json) showed December 23 at 16:57 UTC. The newest hour was nine days old at the check. The gap between hour start and latest update was six days and thirteen hours. This snapshot cannot establish first publication of individual rows or the typical delay.

The retrospective classifier requires the preceding hour's entries. The weekly feed cannot reliably supply them. The planning page instead shows a historical fraction for the requested station, weekday and New York departure hour. It has no two-hour shift. High demand means entries reached the station's fixed 2023 80th percentile. The reference year is 2025, the last full year in the local snapshot. The planner omits ambiguous and nonexistent hours and requires 20 comparable observations. Days with the same weekday share a profile. Holidays, disruptions and changes in service can make a particular date different.

## Historical replay

We froze 2024 counts and tested February 1, 2025 through January 26, 2026 in four consecutive 90-day blocks. January allowed a month for publication. We used the retained snapshot, which can include later revisions. This is a retrospective simulation, without archived publication vintages. Of 3,611,871 observed station-hours, 951 lacked enough matching history.

| Method | Scored hours | ROC-AUC | Brier score |
|---|---:|---:|---:|
| Previous planner at the displayed hour | 3,610,920 | 0.8065 | 0.2058 |
| Previous planner shifted by two elapsed hours | 3,609,316 | 0.9057 | 0.1540 |
| Historical frequency at the selected hour | 3,610,920 | 0.9624 | 0.0672 |

The old method used the planner code from 075802d with its saved model and lookup tables. This reconstructs the code path, not archived user sessions. Realignment excludes unavailable origins at the start and clock changes. The old classifier was trained on observed lags and served historical proxies. The replacement uses only the annual counts. Its mean of 20.74% was below the observed 25.30%, so the interface labels percentages as historical frequencies.

| Day within block | Observations | ROC-AUC | Brier score |
|---|---:|---:|---:|
| 1–7 | 278,994 | 0.9675 | 0.0651 |
| 8–30 | 921,972 | 0.9638 | 0.0654 |
| 31–90 | 2,409,954 | 0.9614 | 0.0681 |

These slices compare different calendar dates with the same frozen input. They do not isolate a causal effect of forecast lead time.

We separately checked the actual 2025 profile file against February 1 through March 2, 2026. Across 303,708 eligible hours, ROC-AUC was 0.9731 and Brier score was 0.0549. This short period cannot validate the full current 90-day window.

## Departure suggestions

For each eligible hour, consider available hours up to two hours earlier or later on the same date. Keep the selected hour unless a rate is strictly lower. Break ties by distance, then earlier hour. The replay assumes advance planning. On the current day, the page also excludes earlier hours.

The suggested hour changed in 1,473,983 cases. Both hours had observed entries in 1,471,324 pairs. The suggestion had fewer entries in 1,327,245 pairs (90.2%) and equal entries in 7,749. These overlapping station-hour comparisons weight each case equally. They do not measure actual passengers, occupancy or time saved. Missing observations are never treated as zero.

## Reproduction

Run from the repository root with the [cleaned snapshot](../../DATA.md). The annual profile requires local Parquet files. Calendar rendering uses only the committed JSON and Python standard library on Linux with timezone data.

    python -m scripts.check_freshness
    python -m scripts.forecast --year 2025
    python -m scripts.generate_forecast_tool
    python -m scripts.backtest_planner

For the optional legacy replay, extract just the earlier generator and its input into a temporary directory. The model and station metadata on the development branch are unchanged from 075802d.

    archive=$(mktemp -d)
    git archive 075802d scripts/forecast.py data/lag_lookup.json | tar -xf - -C "$archive"
    PYTHONPATH=".:$archive/scripts" python results/planner/replay.py

[Planner metrics](backtest.json) and [legacy metrics](legacy.json) contain exact values. The two-hour classifier uses different eligibility rules and is evaluated separately.
