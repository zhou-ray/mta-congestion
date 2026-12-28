# Sprint 14 · How uncertain is an hourly entry forecast?

**Use volume- and day-specific intervals in the private trial.** A single margin looked accurate overall but missed nearly 85% of observations in the highest predicted volume band. Tailoring the margin raised coverage there from 15.3% to 92.8% across 25,250 forecast pairs.

![Coverage by predicted entry band](coverage.png)

## Calibration

The [protocol](protocol.md) was committed before fitting. We retained the [Sprint 13 corrected mean](../demand/benchmark.md) and calibrated on 3,713,222 observed forecasts from July 31 through December 31, 2025. The pooled absolute residual radius was 104.55 entries. The alternative uses 11 forecast bands and three calendar categories. Holidays take precedence over weekends. Thirty cells had at least 1,000 calibration pairs. Three borrowed their volume band's radius. The [locked table](calibration.json) includes the fitted model hash and sample counts.

For each forecast, subtract and add its calibrated radius, round outward to whole entries and floor the lower limit at zero. The model can produce a wider interval on a busy weekday than on a quiet overnight hour. For example, a weekday prediction of 8 entries gives a range of 0–16. Bounds describe reported station entries, not passengers on a train.

## Retrospective replay

At 14 days of simulated publication delay, 8,653,169 scored forecasts covered 3,183,890 distinct observed station-hours. Both methods used identical predictions. The replay verified the row counts and R6 MAE against Sprint 13 at every delay.

| Method | Coverage | Actual below | Actual above | Mean width in entries | Interval score ↓ |
|---|---:|---:|---:|---:|---:|
| Pooled | 90.73% | 5.12% | 4.15% | 182.55 | 483.04 |
| Volume and day type | 91.60% | 4.22% | 4.18% | 191.50 | 318.95 |

The tailored intervals were 4.9% wider on average but reduced interval score by 34.0%. The score adds 20 entries of penalty per entry outside the bounds to each interval's width. The 95% paired bootstrap interval for the score difference was −180.53 to −149.31 across 5,000 draws of 47 target weeks. The corresponding coverage interval was 90.81–92.33%. Coverage exceeded the nominal target overall.

- Conditional coverage was 91.74% with a 7-day delay and 91.45% with a 21-day delay. No recalibration was performed.
- Coverage ranged from 92.18% for leads 1–7 to 91.01% for leads 61–90. The highest 2023 station volume tier reached 89.77%.
- Holiday coverage was 87.38% versus 92.29% on other weekdays and 90.40% on other weekends. Monitor holidays separately. Do not tune these margins against the replay.

The [trial checks](decision.json) passed. [All slices](scores.csv) report coverage as a fraction and band labels as inclusive lower edges. Historical revisions, missing outcomes, overlapping targets and earlier inspection of 2026 limit generalization. Coverage is empirical across forecasts and cannot promise 90% reliability at an individual station. Prospective validation remains necessary.

## Reproduce

From the repository root with pinned dependencies, use the [Sprint 13 setup](../demand/benchmark.md#scope-and-reproducibility) through ML fitting to populate the ignored annual arrays and R6 model. Use a separate checkout when regenerating the locked table. The plot needs only saved scores.

    python -m scripts.volume_intervals fit
    python -m scripts.volume_intervals evaluate
    MPLBACKEND=Agg python -m scripts.plot_intervals
    python -m unittest discover -s tests

For batch inference, pass predictions and aligned weekend and holiday flags to scripts.volume_intervals.bounds with the matching calibration table. No future entry observations are required. This branch leaves the public planner unchanged.
