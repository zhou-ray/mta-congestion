# Sprint 14 · 90% prediction intervals for hourly subway entries

Freeze before fitting. Retain Sprint 13 R6 and its observed supported subway population. Calibrate once on July 31–December 31, 2025 issues at a simulated 14-day delay. Evaluate on February 1–December 16, 2026 at 14, 7 and 21 days without refitting. Prior inspection of 2026 point errors makes this retrospective.

Compare a single pooled absolute residual radius with a conditional radius. For the latter group by predicted entries with lower edges 0, 10, 25, 50, 100, 200, 400, 800, 1600, 3200 and 6400 and day type (NY holiday, otherwise weekend or weekday). Require 1,000 calibration pairs per group, falling back to its volume band then pooled. Use the ceiling of 0.9 × (n+1) as a one-based order statistic. Round the lower endpoint down and upper endpoint up and clip at zero. The score is width plus 20 times the distance outside the interval, zero penalty inside.

Report coverage, both tails, mean width and interval score. Inspect lead, day type, tier, borough and forecast band. Use 5,000 paired Monday-start target-week bootstrap draws (seed 42) for conditional coverage and the interval score difference at 14 days. Repeated targets, temporal dependence, missing outcomes and revisions preclude a distribution-free coverage guarantee.

For a private trial require conditional coverage of 88–92% at each delay, lower mean score with paired upper bound below zero at 14 days, and at least 85% coverage in each day type, lead band and 2023 volume tier at 14 days. These are engineering tolerances. If missed, report failures without tuning on 2026. No public release.
