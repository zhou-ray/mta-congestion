# Does XGBoost earn its complexity?

**Keep the historical planner for public departures.** On comparable 2026 observations it had the lowest Brier score. Full XGBoost had slightly better average precision and benefited from calibration, but it assumes recent counts unavailable from the weekly feed. Removing those inputs erased its ranking advantage.

![Probability quality, ranking and calibration](scorecard.png)

## Matched comparison

The [protocol](protocol.md) was committed at 04cb24c before fitting. We used the [December 2026 snapshot](../snapshot/README.md). High demand means entries at the target hour reached the station's 2023 80th percentile. Every target was two elapsed hours after the origin. Timestamps use New York time. Split boundaries exclude cross-period targets.

| Phase | Eligible origins | Use |
|---|---:|---|
| 2023 | 3,450,061 | Fit six models |
| 2024 | 3,534,392 | Early stopping for both tree models |
| 2025 | 3,532,149 | Fit calibrators separately from early stopping |
| Feb 1 – Dec 16, 2026 | 3,105,665 | Start after the annual publication allowance |
| Matched evaluation | 3,104,525 | Exclude 1,140 unsupported planner cases for every method |

The 428 station IDs are all represented. Both lag availability and the planner's 20-observation minimum condition this cohort. Real-time eligibility is unknown. These dates were examined previously. Results are retrospective and differ in scope from the [longer classifier evaluation](../retrospective/README.md).

## What the models add

| Method | ROC-AUC ↑ | Average precision ↑ | Brier ↓ | Log loss ↓ | ECE ↓ |
|---|---:|---:|---:|---:|---:|
| 2023 station, target weekday and hour | .9484 | .8919 | .08277 | .6272 | .0675 |
| XGBoost, 34 features | .9494 | .8876 | .08077 | .2550 | .0257 |
| XGBoost, all 40 features | .9699 | .9307 | .06652 | .2119 | .0454 |
| Full + Platt | .9699 | .9307 | .06111 | .1963 | .0083 |
| Full + isotonic | .9698 | .9298 | .06102 | .1957 | .0060 |
| 2025 planner | .9716 | .9271 | .05846 | .2456 | .0173 |

[All eleven score rows](overall.csv) include global and station rates, logistic regression and both calibrated 34-feature variants. Rates and regression were fit on the same 2023 origins. Frequency falls back to station prevalence for unseen slots. The logistic model uses additive one-hot station, target weekday-hour and holiday effects, with L2 regularization. The default solver reached its iteration limit and was replaced with Newton-Cholesky at the same tolerance. Both XGBoost models used 500 rounds, class weighting and the existing seed. The 34-feature variant drops three lags and three rolling statistics. The fixed 2025 planner uses newer history and all unambiguous observed hours. Its advantage cannot be attributed to algorithm choice alone.

- **Value of recent counts.** Full minus reduced XGBoost Brier was −0.01424, with a paired 95% interval of −0.01512 to −0.01338. Average precision rose from .8876 to .9307. These inputs would require an additional timely feed.
- **Calibration.** Platt scaling fits a sigmoid on margins. Isotonic regression fits a monotone mapping on probabilities. Isotonic reduced full-model Brier by 8.3% and ten-bin expected calibration error from 4.54 to 0.60 percentage points. The observed rate was 27.39% versus mean scores of 31.93% raw and 26.79% after isotonic calibration.
- **Planner comparison.** Isotonic full XGBoost minus planner Brier was +0.00256, with a paired 95% interval of −0.00118 to +0.00558. The point estimate favors the planner, but the sign is uncertain. Historical frequencies were exactly zero or one on [1,704,819 rows](planner_extremes.json). The opposite outcome occurred 5,708 times. Log loss heavily penalizes these errors, even with float64 machine-epsilon clipping.
- **Cost.** Scoring matched rows took 0.093 seconds for the loaded planner and 1.90 seconds for full XGBoost before calibration. [Local timings](costs.csv) exclude feature construction and disk reads. Calibrator times are incremental. No fit time is assigned to the frozen planner.

[Paired intervals](paired_brier.csv) resample seven-day blocks starting February 1 with all stations kept together, 5,000 draws, seed 42. Each draw weights by row count, including the partial last block. Intervals describe variation across observed weeks conditional on fitted models. They do not cover retraining uncertainty, longer-term changes or multiple comparisons.

## When results change

The planner scored better on weekdays, at weekday peaks and in each volume quartile by pooled Brier. Full isotonic XGBoost did better on weekends (.0488 vs .0532) and holidays (.0683 vs .1253). See [all segments](segments.csv). Peak means weekday target hours 07–09 and 16–18 inclusive. The complement includes weekends. Station volume uses 2023 tiers.

On 117,857 holiday observations, even the reduced isotonic model scored .0829. It beat the planner on only six of [twelve holiday dates](holiday_brier.csv), including large improvements on Thanksgiving and Labor Day. A blanket holiday override would need prospective validation. A practical next experiment is to smooth extreme historical rates and test holiday adjustments on new dates.

## Reproduce

From the project root, install the pinned dependencies and use the original research partitions and local bundle matching the [manifest](../retrospective/manifest.json). The script verifies hashes, writes intermediate rows under ignored data/cache/benchmark and leaves the production planner unchanged.

    python -m scripts.benchmark_models
    python -m scripts.plot_benchmark
    python -m unittest discover -s tests

The plot alone can be rebuilt from the committed score table. The [coverage file](coverage.json) records counts before and after matching.
