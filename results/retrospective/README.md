# Two-hour station ridership evaluation

The classifier ranks the risk that an observed station-hour will reach the station's 2023 80th percentile two elapsed hours later. The 2025+ period was previously inspected. This is a retrospective comparison and assumes recent ridership is already available. It does not measure real-time feasibility, crowding on board a train, or the performance of the 90-day planner.

## Experiment

| Period | Eligible origins | ROC-AUC | Use |
|---|---:|---:|---|
| 2023 | 3,470,517 | | Fit model, station statistics, tiers and thresholds |
| 2024 | 3,559,132 | 0.9746 | Early stopping |
| January 2025 through March 2, 2026 | 4,157,302 | 0.9711 | Retrospective evaluation |

All 428 IDs are represented. The last target is March 2 at 23:00 local time. Scores above 0.5 flag high demand. The run used all 500 boosting rounds with seed 42. Class weighting used the negative-to-positive ratio in the corrected training rows (3.8325). We did not tune on the evaluation period.

| Actual outcome | Predicted normal | Predicted high |
|---|---:|---:|
| Normal | 2,830,462 | 271,401 |
| High | 109,773 | 945,666 |

Precision was 77.70%, recall 89.60%, F1 83.23% and average precision 0.9262. The Brier score was 0.0648 and log loss was 0.2069. [Full metrics](metrics.json) distinguish average precision from trapezoidal PR-AUC.

![Calibration, target-hour scores and monthly ROC-AUC](diagnostics.png)

**Calibration is the main limitation.** Mean score was 30.36% against a 25.39% event rate. In the 0.5–0.6 bin the mean score was 55.0% and 35.8% of targets were high. All ten bins overestimated risk. The chart uses [ten equal-width bins](calibration.csv) and row-weighted absolute calibration error was 4.97 percentage points. Fit any future calibrator on a separate chronological period.

Across complete months, ROC-AUC ranged from 0.9663 to 0.9773. March 2026 includes only two days. Brooklyn had the lowest borough ROC-AUC (0.9651). Staten Island has only two stations. Inspect the denominators in the [borough](borough.csv), [station](station.csv), [target hour](target_hour.csv) and [target month](target_month.csv) tables. Groups with undefined metrics have empty cells.

## Why two older scores differed

We replayed both versions using the same unmodified pre-cleaning Parquet snapshot, the same saved model and name-keyed thresholds from commit 1579f95, and the same 3,257,138 evaluation rows. The evaluation script is identical across revisions. Only src/station_features.py changed among the source modules.

| Replay | Station inputs | ROC-AUC | Precision | Recall |
|---|---|---:|---:|---:|
| [84a0e6d](legacy-original.txt) | Per-fare row statistics across the available data, including evaluation dates | 0.9520 | 0.70 | 0.88 |
| [1579f95](legacy-planner.txt) | Precomputed station JSON using hourly aggregates | 0.9106 | 0.88 | 0.30 |

The change in station features explains the discrepancy between replays. The original run used future data. Both legacy paths used name-based thresholds and row-based offsets. The corrected run changes observation eligibility, feature definitions, labels and the fitted model, so the difference in scores cannot be attributed to one fix.

## Reproduction

Use Python 3.12 and the repository requirements. Start from the [cleaned local snapshot](../../DATA.md), matching the 39 file hashes in [manifest.json](manifest.json). Raw data and trained models stay local. A current download can differ. From the project root run the following in order.

    python -m unittest discover -s tests
    python -m scripts.check_features
    python -m scripts.experiment train
    python -m scripts.experiment evaluate_2025

The last two commands regenerate the bundle, manifest, diagnostics, timing files and metrics. The two legacy logs and this narrative document the original comparison. Replays require the separate original snapshot. Use the original root evaluate_2025.py at 84a0e6d and scripts/evaluate_2025.py at 1579f95 with the corresponding source trees and legacy artifacts.

Training including feature construction and validation took 121.4 s with 3.82 GiB peak RSS. Scoring and aggregate evaluation took 46.7 s with 1.70 GiB peak RSS. The chart was rendered separately for this run. Timings exclude data downloads and are machine-specific. The legacy replays ran concurrently. Resource files identify the base revision used for fitting. Evaluation reporting code was developed during the run. See [training output](training.txt), [training resources](train.json) and [evaluation resources](evaluate_2025.json).
