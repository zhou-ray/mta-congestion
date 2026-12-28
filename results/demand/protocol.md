# Hourly demand benchmark · frozen before Sprint 13

This is a design decision for a retrospective comparison. Record changes in a new protocol version before running affected experiments. The 2026 period has already been inspected. Reserve genuine prospective claims for forecasts archived before their outcomes.

## Target and eligibility

Predict the conditional mean of reported hourly entries for each of the 424 subway complex IDs. The local New York hour is the beginning of the interval. Sum ridership across validated fare keys once. Transfers are already included. Use IDs as strings. Exclude ambiguous and nonexistent hours. Keep real zeros if supplied, leave absent labels unknown and retain valid extremes. Do not use future gap lengths or closure diagnoses as features. A supported prediction does not certify that a station is open.

At each issue, use the last 364 calendar days ending on issue date minus 14 days inclusive. Repeat evaluation at 7 and 21 days without retuning. Match station, local weekday and hour. Require 20 observed matches. Use the same supported grid for every model. Track unsupported cells, days since the last matching observation and missing outcomes separately. Report a sensitivity slice excluding stations with no observations in the last seven available days. Do not infer service status from gaps.

The displayed **typical** value is R1. Relative deviation equals 100 × (prediction − R1) / R1 when R1 is positive. Also show the absolute difference. A deviation from a seasonal reference is distinct from an observed forecast error.

## Time and candidates

Use the retained [manifest](../retrospective/manifest.json) and the issue dates in scripts.operational. Issue every 30 days with leads 1–90 starting on issue day and clip targets at each phase end. Enforce publication gaps between target phases. Rolling features may refresh from eligible history. Freeze learned parameters and model choices before scoring the final period.

| Phase | Eligible targets inclusive | Use |
|---|---|---|
| History | 2023 | Station attributes, initial seasonal history |
| Fit | Feb 1–Dec 31, 2024 | Train future regression candidates |
| Selection | Feb 1–Jun 30, 2025 | Choose baseline and ML candidate independently |
| Reserved | Jul 31–Dec 31, 2025 | Future interval calibration only |
| Retrospective test | Feb 1–Dec 16, 2026 | One locked comparison |

1. Sprint 13A builds R0 last available match, R1 arithmetic mean, R2 median and R3 weighted mean with a 13-week half-life measured from the newest scheduled matching slot. Ignore missing history and normalize observed weights. R2 targets a median and serves as an absolute-error comparator. Save selection results and code revision before testing. Keep 2026 regression scores sealed until 13B candidates are locked.
2. Sprint 13B compares direct squared-error XGBoost R5 and an additive correction to R1, R6. Clip negative outputs to zero. Record hyperparameters, sample rule and seed before fitting. Use calendar and historical features available at the cutoff. Exclude the legacy two-hour lags. Select by lowest validation MAE within each family. For differences within 0.5% relative, prefer the simpler method in order R1, R0, R2, R3 or R5, R6. Always report R1.

## Scoring and promotion

- Score observed, supported issue × station × target pairs. Count repeated forecasts and distinct targets separately. Report coverage over all eligible slots and over observed labels. Reject unequal support or invalid predictions.
- Primary MAE is mean absolute entry error. WAPE is total absolute error divided by total observed entries on the same rows. They rank models identically on a fixed sample. Report RMSE, mean prediction minus actual, equal-station average MAE and volume bias to detect large misses and systematic undercounting. Omit ratios with zero denominators.
- Break down by leads 1–7, 8–30, 31–60 and 61–90, borough, 2023 volume tier, hour, weekend, New York holiday and delay. For top-10 recall compare predicted and observed rankings only on fully measured and supported subway hours, breaking ties by ID. Report eligible hours. Never extrapolate these results to incomplete hours.
- Require ≥2% lower MAE versus the selected baseline at 14 days, a paired 95% interval entirely below zero for candidate minus baseline MAE, lower MAE at both other delays, no worse station-macro MAE and absolute aggregate bias ≤2% of observed volume. These are proposed engineering tolerances, not empirically established rider preferences. Resample target weeks jointly 5,000 times with seed 42, pooling sums and counts per draw. Keep overlapping forecasts for a target together. This does not eliminate all serial dependence.
- If criteria fail, keep the seasonal baseline as the reference and investigate bias before publishing volume estimates. No automatic deployment. Revisions in the retained snapshot limit historical as-of claims. Validate prospectively with a separate volume archive.
