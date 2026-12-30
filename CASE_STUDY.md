# Forecasting subway entries with delayed ridership data

[Try the map](https://zhou-ray.github.io/mta-congestion/dashboard/) · [Live evaluation](https://zhou-ray.github.io/mta-congestion/performance/) · [Model and archives](https://github.com/zhou-ray/mta-congestion/releases)

## A commuter who cannot leave earlier

Someone who has to arrive at work by nine may have little flexibility about when to leave. They can still use a forecast to decide which nearby station to enter or how much extra time to allow. The map lets them compare up to three stations at a fixed hour. A station with more entries can still be quieter than its own usual pattern. The **vs. typical** layer makes that distinction visible.

An entry count measures traffic entering a station. Platform density, onboard crowding and wait times require other measurements. The map cannot guarantee a quieter ride.

## The feature that would have broken deployment

An early classifier predicted whether demand would cross a station-specific threshold two hours ahead. It ranked cases well in a historical replay, but recent counts available in a completed dataset would have been missing when the forecast was issued. MTA publishes the data in batches.

On [3.10 million matched cases](results/benchmark/README.md), a historical frequency estimate scored 0.05846 on Brier loss versus 0.06102 for calibrated XGBoost. Lower is better, and the paired interval for the difference included zero. I kept the frequency estimate for the [departure planner](https://zhou-ray.github.io/mta-congestion/). For the map I changed the target to hourly entry volume, which supports comparisons across stations.

## Establishing a consistent history

The [December 26 snapshot](results/snapshot/README.md) contained 99,283,346 fare rows across 48 monthly partitions. Of 428 complex IDs, 424 represented subway complexes. Two represented tram stops and two represented Staten Island Railway. DuckDB aggregated the fare categories into station-hours before feature generation.

A new download changed the historical overlap by 1,644,010 rows. A full outer join identified 1,661,681 old-only keys and 17,671 new-only keys. Counts also changed within shared keys. Without the original API responses I could quantify the differences but could not assign every change to a source revision or ingestion error. The experiments use a single reconciled snapshot.

A watermark alone misses corrections behind the latest timestamp. In an [offline December refresh](results/engineering/README.md), adding December and rechecking October and November took 155 simulated requests versus 628 for a full year. Both paths produced identical row values. The incremental path used **76.9% fewer uncompressed JSON bytes**. Older corrections outside that window still require a backfill.

## Testing what the model adds

For each issue I moved the available-data cutoff back by 14 days and built features from the preceding 364 available days. A prediction required at least 20 matching observations for that station, weekday and hour. I also tested 7- and 21-day delays. This simulates publication lag using a fixed snapshot. It cannot reconstruct every historical revision. Earlier analyses had also examined the 2026 dates.

| Period | Decision |
|---|---|
| 2024 | Fit the two boosted models on the same 2,274,319 sampled predictions |
| February–June 2025 | Select the seasonal median and the boosted correction on 3,542,390 observed predictions |
| Late 2025 | Calibrate prediction intervals separately |
| 2026 | Replay overlapping forecast windows with model choices locked |

The direct model learned the entry count. The correction model learned the difference between the observed count and a 52-week seasonal mean. At inference I added its signed adjustment to the mean and clipped the result at zero. The mean supplies each station's usual scale, while the trees can adjust for holidays, trends and recent seasonal patterns.

| Model | 2026 MAE in entries per station-hour | WAPE |
|---|---:|---:|
| Seasonal mean | 50.46 | 13.73% |
| Seasonal median | 48.14 | 13.10% |
| Direct XGBoost | 48.56 | 13.22% |
| Mean plus XGBoost correction | **43.79** | **11.92%** |

Direct XGBoost narrowly lost to the median. The correction lowered MAE by **9.0%** against that median. The replay contained 8,653,169 forecast pairs for 3,183,890 distinct station-hours. To account for shared calendar effects, I resampled the same 47 target weeks for both models in 5,000 paired draws. The estimated reduction was 4.34 entries, with a 95% interval of 1.74–7.14. [Benchmark](results/demand/benchmark.md) · [Paired estimates](results/demand/paired.csv)

![Retrospective replay error across models and forecast horizons](results/demand/volume.png)

The average hid a tradeoff. Weekday peak MAE fell from 88.50 to 69.23, while weekend MAE increased from 47.55 to 47.82. For identifying the busiest ten stations, the simple mean achieved 93.40% recall versus 93.39% for the correction. The evidence for using the model is strongest when the size of the error matters.

## A 90% interval that failed at busy stations

A common error margin covered 90.73% of observations overall, yet only 15.3% in the highest predicted volume band. I grouped calibration errors by 11 predicted volume bands and three day types. Sparse groups borrowed the corresponding volume band's margin.

Coverage in the highest band rose to **92.8%** across 25,250 forecast pairs. Average width increased from 182.55 to 191.50 entries. The interval score, which penalizes both width and missed observations, improved by 34.0%. Overall coverage reached 91.60%. [Calibration protocol and results](results/intervals/README.md)

![Prediction interval coverage across predicted volumes](results/intervals/coverage.png)

## What would change the decision?

GitHub Actions refreshes inputs twice weekly, runs the frozen model, archives forecasts and publishes a static dashboard. A separate daily job checks source lag, scheduled jobs, supported slots and the deployed files. A refresh does not retrain the model. [Operational guide](results/network/README.md)

The [prospective report](results/network/performance.md) compares R6 with the **seasonal mean** available in every archive. The retrospective 9.0% comparison used the **median**. The two comparisons answer different questions. The headline uses one forecast per target day, while horizon diagnostics keep every issue. A long-range forecast takes longer to become scoreable than a next-day forecast.

I would revisit the correction if the mean consistently ties or beats it over multiple observed weeks, especially during weekday peaks. I would also check interval coverage by demand level before changing the margins. The historical replay alone cannot establish live accuracy.
