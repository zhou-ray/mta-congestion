# Sprint 13 implementation lock

Supplement to the [protocol](protocol.md), before regression fitting or validation scoring.

Use full validation and retrospective grids. During fit only, sample 25% of supported observed pairs independently with NumPy default_rng(42) in issue, date, lexicographic station ID and hour order. Use one identical sample for both models at 14 days. Use CPU XGBoost hist, squared error, 180 rounds, depth 6, learning rate 0.07, four threads, seed 42 and remaining library defaults. Fit R5 to entries and R6 to entries minus R1. Both see the same features from scripts.volume.batch. Weekend means with no observations use zero as a feature fallback only. Use the 2023 observed-mean quartiles within the 424 subway complexes for reporting. Define peak as weekdays 07–09 and 16–18 inclusive. Ages count calendar days from last matching observation to history cutoff.

Use Monday-start local target weeks and percentile intervals on pooled absolute-error differences. Report all six models on matched grids. Only the independently selected pair determines the trial decision. Preserve July 31–December 2025 for interval calibration.
