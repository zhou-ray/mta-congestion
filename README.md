# NYC Subway Demand Forecasting

Compare hourly entry forecasts across **424 subway complexes** for the next **90 days**. The map shows expected entries, the difference from a typical hour and a 90% prediction interval. These estimates describe station traffic. They cannot tell you how full a train will be.

**[Open the forecast map](https://zhou-ray.github.io/mta-congestion/dashboard/)** · [Read the case study](CASE_STUDY.md) · [Check live accuracy](https://zhou-ray.github.io/mta-congestion/performance/)

[![Production health](https://github.com/zhou-ray/mta-congestion/actions/workflows/monitor.yml/badge.svg?branch=main)](https://github.com/zhou-ray/mta-congestion/actions/workflows/monitor.yml) · [What the checks cover](results/network/README.md#production-health)

**Try it in a minute.** Search for Penn Station, choose a weekday at 8 AM New York time and pin a second station. Switch from **Expected entries** to **vs. typical**. The busiest station by volume may be having a quieter morning than usual. Check the issue date and data cutoff before interpreting the result.

## Key findings

| Question | Evidence |
|---|---|
| Did boosting help? | Direct XGBoost lost to a seasonal median. Predicting a correction to the mean reduced **retrospective MAE by 9.0%** versus that median in a 2026 replay with a simulated 14-day delay. [Six-model benchmark](results/demand/benchmark.md) |
| Were the busiest hours reliable? | Calibrating by predicted volume and day type raised 90% interval coverage from **15.3% to 92.8%** in the highest predicted volume band. [Calibration study](results/intervals/README.md) |
| Does the advantage persist in production? | [Prospective results](results/network/performance.md) compare archived forecasts with a seasonal **mean** on matched observations as the MTA publishes them. |

## How it runs

Python retrieves MTA data from Socrata. DuckDB aggregates monthly Parquet partitions. GitHub Actions refreshes inputs on Mondays and Thursdays, runs a frozen XGBoost model and publishes the verified site to GitHub Pages. A separate daily check verifies the public files and data freshness.

[Reproduce the forecast](results/network/README.md) · [Evaluation protocol](results/demand/protocol.md) · [Data readiness](results/demand/README.md)

[Download the R6 model](https://github.com/zhou-ray/mta-congestion/releases/tag/model-r6) · [Browse forecast archives](https://github.com/zhou-ray/mta-congestion/releases) · [Inspect refresh runs](https://github.com/zhou-ray/mta-congestion/actions/workflows/refresh_demand.yml)

**See a surprising forecast?** [Open an issue](https://github.com/zhou-ray/mta-congestion/issues/new?template=forecast.md) with a dashboard link and what you observed. Contributions are welcome, especially reproducible comparisons with the seasonal baseline. Please leave credentials and raw data out of issues and pull requests.

## Historical tools

**[Plan a departure](https://zhou-ray.github.io/mta-congestion/) · [Explore station demand](https://zhou-ray.github.io/mta-congestion/visualizations/map.html) · [Replay a week](https://zhou-ray.github.io/mta-congestion/visualizations/animation.html)**

Pick a station and a New York departure hour. The planner shows how often that hour was busy on matching weekdays over the latest 52 complete weeks of available data and suggests a quieter option within two hours when available. A busy hour reaches the station’s 2023 80th percentile for entries. Entries measure station demand. They cannot tell you how crowded a particular train will be.

![High-demand share by weekday and New York hour in 2024](visualizations/1_congestion_heatmap.png)

<details>
<summary>Why the historical planner and the forecasting model differ</summary>


The MTA publishes hourly ridership in weekly batches. A two-hour model using recent entries would need information unavailable at departure time. The public planner uses historical frequencies and requires at least 20 comparable observations. The [scheduled refresh](DATA.md#planner-refresh) checks the feed twice a week and rolls the 90-day calendar forward. The 364-day reference window advances with the latest complete New York day in the feed. The research model stays frozen. Holidays and disruptions can change conditions.

| Experiment | Evidence | Interpretation |
|---|---|---|
| [Rolling planner](results/adaptive/README.md) | 6.34% lower Brier score than the fixed 2025 profile | 8,651,797 matched forecast cases in a 2026 replay with overlapping forecast windows and an assumed 14-day publication delay. Quieter departures in 89.90% of measurable changed pairs. |
| [Fixed planner replay](results/planner/README.md) | 0.9627 ROC-AUC across 3,600,083 eligible station-hours | Frozen 2024 profiles evaluated over 360 days starting February 2025. Among 1,465,946 measurable pairs where the suggestion changed, 90.3% had fewer entries at the suggested hour. |
| [Two-hour XGBoost](results/retrospective/README.md) | 0.9708 ROC-AUC and 0.9293 average precision across 6,942,535 origins | Fit in 2023, validated in 2024 and evaluated retrospectively from January 2025 through December 16, 2026. This period had been examined previously. |

The experiments use different inputs and evaluation windows. The classifier overestimated high demand on average. See [calibration](visualizations/8_calibration_curve.png) and [monthly ranking metrics](visualizations/4_performance_progression.png). Neither study measures passenger outcomes.

### Does machine learning improve the planner?

On **3,104,525 matched predictions** in 2026, the 2025 planner had a Brier score of 0.05846 versus 0.06102 for isotonic-calibrated XGBoost (lower is better). The paired interval for the difference includes zero. XGBoost had slightly higher average precision but required recent counts unavailable in the weekly feed. See the [matched benchmark, calibration and holiday analysis](results/benchmark/README.md).

A [separate experiment with delayed inputs](results/operational/README.md) compared six approaches against the current rolling planner. With a simulated 14-day delay, calibrated boosted corrections reduced Brier score by 10.4% but suggested changing departure nearly twice as often. The public planner still uses rolling frequencies.

</details>

## Data and engineering

Python fetches Socrata records into monthly Parquet partitions. DuckDB aggregates fare rows by station complex ID and hour before feature generation. The [December 26 snapshot](results/snapshot/README.md) covers 99,283,346 cleaned rows and 428 complex IDs including tram and Staten Island Railway records. Historical revisions mean a new download may differ.

A simulated December 2025 refresh transferred **76.9% fewer uncompressed JSON bytes** than a full-year reload and produced identical rows. The watermark policy rechecked October and November alongside December. See [benchmark setup, storage and memory measurements](results/engineering/README.md).

## Run locally

Open `visualizations/forecast.html` directly for the standalone planner. The two Leaflet maps need internet access for scripts and tiles. The station map compares high-demand shares across 2023 and 2024 and shows station-level evaluation ROC-AUC. Playback compares 2025 weekday averages with October 6–12, 2025. Size and color use a shared scale capped at the 95th percentile of weekday station-hour means. Missing hours are omitted.

### Offline checks after installation

Use Python 3.12. On macOS install OpenMP with `brew install libomp`.

```sh
git clone https://github.com/zhou-ray/mta-congestion.git
cd mta-congestion
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m unittest discover -s tests
python -m scripts.visualizations --saved
python -m scripts.generate_forecast_tool
python -m scripts.generate_map
python -m scripts.generate_animation
```

### Rebuild from source

For this version, see the [snapshot reproduction instructions](results/snapshot/README.md). The commands below use the live feeds and may produce different results. Read [the refresh policy](DATA.md) first. Use a separate checkout because ingestion can replace partitions and subsequent commands overwrite results. Set `SOCRATA_APP_TOKEN` in a private `.env`. The raw snapshot and fitted retrospective model are excluded from Git.

```sh
python -m scripts.backfill
python -m scripts.ingest_2025
python -m scripts.check_features
python -m scripts.experiment train
python -m scripts.experiment evaluate_2025
python -m scripts.forecast --year 2025
python -m scripts.backtest_planner
python -m scripts.visualizations
python -m scripts.generate_forecast_tool
python -m scripts.generate_map
python -m scripts.generate_animation
```

The charts and map labels describe the saved evaluation window. Review dates before publishing a new snapshot. Use the linked reports for current figures. Older notebooks and legacy model files document prior experiments.
