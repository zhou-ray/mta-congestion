# Two-hour station ridership evaluation

The classifier ranks the risk that an observed station-hour will reach the station's 2023 80th percentile two elapsed hours later. The 2025+ period was previously inspected. This is a retrospective comparison and assumes recent ridership is already available. It does not measure real-time feasibility, crowding on board a train, or the performance of the 90-day planner.

## Experiment

The [snapshot](../snapshot/README.md) spans January 2023 through December 16, 2026. We fitted station statistics, thresholds and XGBoost on 3,450,061 eligible 2023 origins, validated on 3,534,392 origins in 2024 (0.9749 ROC-AUC), and scored 6,942,535 origins from January 2025 onward. The final target was December 16 at 23:00 local time. All 428 IDs are represented.

[Metrics](metrics.json) show 0.9708 ROC-AUC and 0.9293 average precision. A score above 0.5 yielded 78.41% precision, 89.41% recall and 83.55% F1. The model overestimates average risk (31.08% mean score versus 26.29% observed). Ten-bin expected calibration error was 4.79 percentage points. Reserve a separate chronological window before fitting a calibrator. See [calibration](calibration.csv), [monthly scores](target_month.csv), and [diagnostics](diagnostics.png). December 2026 is partial.

## Why two older scores differed

We replayed both versions using the same unmodified pre-cleaning Parquet snapshot, the same saved model and name-keyed thresholds from commit 1579f95, and the same 3,257,138 evaluation rows. The evaluation script is identical across revisions. Only src/station_features.py changed among the source modules.

| Replay | Station inputs | ROC-AUC | Precision | Recall |
|---|---|---:|---:|---:|
| [84a0e6d](legacy-original.txt) | Per-fare row statistics across the available data, including evaluation dates | 0.9520 | 0.70 | 0.88 |
| [1579f95](legacy-planner.txt) | Precomputed station JSON using hourly aggregates | 0.9106 | 0.88 | 0.30 |

The change in station features explains the discrepancy between replays. The original run used future data. Both legacy paths used name-based thresholds and row-based offsets. The corrected run changes observation eligibility, feature definitions, labels and the fitted model, so the difference in scores cannot be attributed to one fix.

## Reproduction

Use Python 3.12 and the repository requirements. Start from the [cleaned local snapshot](../../DATA.md), matching the 48 file hashes in [manifest.json](manifest.json). Raw data and trained models stay local. A current download can differ. From the project root run the following in order.

    python -m unittest discover -s tests
    python -m scripts.check_features
    python -m scripts.experiment train
    python -m scripts.experiment evaluate_2025

The last two commands regenerate the bundle, manifest, diagnostics, timing files and metrics. The two legacy logs and this narrative document the original comparison. Replays require the separate original snapshot. Use the original root evaluate_2025.py at 84a0e6d and scripts/evaluate_2025.py at 1579f95 with the corresponding source trees and legacy artifacts.

See [training output](training.txt), [training resources](train.json) and [evaluation resources](evaluate_2025.json).
