# Can delayed data improve departure planning?

**Keep rolling frequencies live and test M5 privately.** Only M5 cleared all [predefined trial criteria](protocol.md). It estimates the chance of reaching the station's 2023 high-entry threshold (80th percentile). Entries are a proxy for station demand. They cannot tell us how full a train will be.

## Retrospective scorecard

With a simulated 14-day publication delay, 11 overlapping forecasts covered 8,730,087 of 8,733,511 observed targets (99.96%) for every model. A station-hour can appear at multiple lead times. Brier measures squared probability error, so lower is better. Success is the share of measurable changes within two hours that had strictly fewer entries than the requested hour.

| Method | Brier | ROC-AUC | Success | Mean selected entries |
|---|---:|---:|---:|---:|
| M0 · Rolling 52 weeks | .05445 | .9748 | 89.85% | 262.8 |
| M1 · Weekend proxy on weekday holidays | .05413 | .9738 | 89.63% | 263.6 |
| M2 · Logistic regression | .05237 | .9770 | 80.83% | 225.4 |
| M3 · Direct XGBoost | **.04844** | **.9806** | 88.24% | **220.2** |
| M4 · XGBoost correction to M0 | .04850 | .9804 | 86.95% | 221.3 |
| M5 · M4 with isotonic calibration | .04879 | .9804 | **90.21%** | 222.1 |

- M5 reduced Brier by 10.4%. The difference was −0.00566 with a [paired 95% interval](paired.csv) of −0.00952 to −0.00229 from 5,000 target-week resamples. The advantage held at 7 and 21 days of delay.
- M3 missed the success floor of 88.85%. Isotonic calibration worsened M4's Brier and calibration error, but tied scores changed which departures were suggested. Success rates compare different sets of trips.
- M5 suggested a change for 79.5% of observed targets versus 44.3% for M0. Of [3,065,541 additional measurable suggestions](decision_counts.csv), 88.6% were quieter, but 410,821 differed by at most five entries in either direction. Extra changes averaged 1.57 hours. Test a minimum benefit threshold and a preference for smaller shifts before rollout.
- Mean entries include unchanged choices on 8,639,667 targets where every method's choice was observed. The difference of −40.74 entries reflects a more aggressive policy. It does not establish a causal benefit to riders.
- [Holiday Brier](segments.csv) fell from .1325 to .0679 across 302,802 forecasts, improving on eight of twelve dates. Veterans Day deteriorated from .0724 to .2427. Ordinary days improved from .0516 to .0481.

## Reproduction

Use the retained Sprint 10A snapshot and station bundle with the repository dependencies. Fit on 2,294,503 sampled 2024 rows. [Select M4](selection.json) on February–June 2025, calibrate on July 31–December 2025 and replay February 1–December 16, 2026. These dates were previously inspected and the snapshot may contain revisions unavailable on historical issue dates.

```sh
python -c "from scripts.adaptive import prepare; prepare(2026)"
python -m scripts.fit_operational
python -m scripts.evaluate_operational
python -m scripts.operational_checks
python -m unittest discover -s tests
```

[Scores](scores.csv) include log loss, average precision and calibration error. [Timings](timing.csv) separate feature construction, M4 prediction and the incremental M5 calibration step with data in memory. The [90-day payload estimate](payload.csv) was 1.30 MB gzipped for M5 versus 0.73 MB for M0 using the same expanded grid. The live planner uses a more compact weekly representation.

## Prospective check

On December 27, 2026 we archived the live planner locally, matched its supported probabilities to M0 and saved 912,764 paired forecasts for December 28 through March 26, 2027. No outcomes have been scored. This was a one-time capture. Keep the original forecasts fixed and score them when actuals arrive.

For a fresh capture, run `python -m scripts.archive_planner` and then `python -m scripts.operational_checks --capture data/prospective/<timestamp>` with matching history and fitted models. The second command verifies the control and refuses to overwrite a saved forecast.

See [Sprint 11B departure policies and private refresh](departures.md) for the follow-up comparison.
