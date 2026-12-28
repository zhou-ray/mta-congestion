# Sprint 13 · How many entries will a station record?

**Advance R6 to uncertainty estimation and a private trial.** Predicting a correction to the 52-week mean reduced mean absolute error by 9.0% versus the selected seasonal median. Direct XGBoost narrowly lost to the median. The existing public planner continues to report historical high-demand frequencies.

![Volume forecast errors by model and lead](volume.png)

## Locked selections

We used [the Sprint 12B protocol](protocol.md) and [implementation settings](design.md). Each issue uses the previous 364 available days, matching station, weekday and local hour with at least 20 observations. We fit on the same 2,274,319 sampled 2024 forecasts for both ML models, including calendar, seasonal volume and trend features. R6 predicts a signed adjustment to R1 and clips the final volume at zero. The correction can use all four historical summaries. No immediate ridership lags are required.

The [baseline](baseline.json) and [challenger](ml.json) selections used 3,542,390 observed February–June 2025 forecasts. Commits 6c81f32 and 5bd60b8 recorded those choices before any 2026 regression scoring. Late 2025 was reserved for interval calibration. Its observations can enter later rolling histories once available.

| Model | Validation MAE | 2026 MAE | RMSE | WAPE | Volume bias |
|---|---:|---:|---:|---:|---:|
| R0 last available match | 54.97 | 61.36 | 196.31 | 16.70% | +0.19% |
| R1 rolling mean | 49.95 | 50.46 | 155.50 | 13.73% | −3.37% |
| R2 median | 46.16 | 48.14 | 157.94 | 13.10% | −1.64% |
| R3 weighted mean | 48.23 | 51.42 | 158.76 | 13.99% | −3.12% |
| R5 direct XGBoost | 44.69 | 48.56 | 176.13 | 13.22% | +0.54% |
| R6 corrected mean | **40.77** | **43.79** | **133.90** | **11.92%** | +0.69% |

Errors are entries per station-hour. WAPE divides total absolute error by total observed entries. Positive volume bias means overprediction. All six models use the same rows at each delay. R1 remains the reference for typical demand.

## What passed and where it failed

At the primary 14-day simulated delay, R6 reduced MAE by 4.34 entries. The [paired 95% interval](paired.csv) was −7.14 to −1.74 for R6 minus R2 using 5,000 joint resamples of 47 target weeks. Equal-station MAE fell from 47.72 to 43.43. With no retuning, MAE fell from 48.01 to 43.51 at 7 days and 48.27 to 44.09 at 21 days. All [trial criteria](decision.json) passed.

[Segment results](segments.csv) at 14 days show where the average hides important differences.

- Weekday peak MAE fell from 88.50 to 69.23 and holiday MAE from 125.77 to 72.96. Weekend MAE rose slightly from 47.55 to 47.82. Matches last seen 7–27 days before cutoff also worsened.
- R6 improved all four boroughs and all four 2023 volume tiers. Gains ranged from 0.45 entries in the Bronx to 11.00 in Manhattan. The seven-day activity sensitivity screen removed no scored cases at this delay.
- R6 beat R2 across all four lead bands. R6 MAE was 43.00 at days 1–7 and 45.27 at days 61–90. Later leads have different target dates because issues are clipped at the period end.
- On 8,476 fully supported and measured issue-hours, top-10 recall was 93.39% for R6, 93.03% for R2 and 93.40% for R1. Keep the simple mean as a ranking comparator. Incomplete hours are excluded from this metric.

## Scope and reproducibility

The [score table](scores.csv) covers 11 overlapping issues from February 1 through December 16, 2026 across 424 subway complexes. Of 8,820,472 eligible forecast slots at 14 days, 7,557 lacked historical support and 159,746 supported forecasts lacked outcomes. We scored 8,653,169 forecasts covering 3,183,890 distinct station-hours, or 99.96% coverage of observed forecast pairs. Missing counts remain unknown. These errors do not establish accuracy on missing hours, network totals or physical crowding.

The dates were previously examined and source revisions may postdate simulated issues. Weekly resampling reduces duplication effects but cannot rule out longer dependence. This is retrospective evidence. A prospective volume archive is still needed.

Run from the repository root with pinned dependencies and the archived Parquet matching the retrospective manifest. Use a separate checkout to preserve original selection records. The selection scripts record the current commit. Fitted models and arrays remain in ignored data/cache/volume. The report alone can run from saved scores.

    python -m scripts.volume
    python -m scripts.fit_volume baseline
    python -m scripts.fit_volume ml
    python -m scripts.evaluate_volume
    MPLBACKEND=Agg python -m scripts.report_volume
    python -m unittest discover -s tests
