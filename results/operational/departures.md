# Sprint 11B · When should the planner suggest moving?

Keep the public rolling planner. The calibrated model improves probabilities, but there is a tradeoff between recommending many changes and leaving travelers at busier hours. No tested penalty simultaneously reduced the change rate, improved success and matched or lowered mean selected entries versus M0.

## Decision rule

Within two hours on the same day, minimize predicted busy probability plus a switching penalty and the same penalty per hour moved. Staying costs nothing extra. A one-point penalty requires a drop of more than two percentage points for a one-hour move or three for two hours. Ties favor staying, then closer, then earlier. Unsupported hours cannot be recommended.

| Rule | Changed | Quieter among measured changes | Mean hours moved | Mean selected entries |
|---|---:|---:|---:|---:|
| Public M0 | 44.26% | 89.85% | 1.63 | 261.63 |
| M5 unrestricted | 79.46% | 90.21% | 1.72 | 221.06 |
| M5 half point | 43.36% | 91.44% | 1.67 | 262.45 |
| M5 one point | 39.95% | 92.18% | 1.66 | 267.73 |
| M5 five points | 29.71% | 94.81% | 1.62 | 285.29 |

[Full counts](departure_policy.csv) use the 11A replay at 14 days of delay. Changes cover 8,730,087 observed forecast targets. Mean entries include staying and use 8,681,390 common decisions across these five policies, a different denominator from 11A. Success is conditional on both hours being measured and a change being suggested. It can increase by skipping harder decisions. Station entries do not measure passenger experience.

We tried five points first, then one and half a point after seeing the results. These comparisons are exploratory. Use the half-point rule as the primary prospective comparison against M0 because its change rate was closest. Retain all five for diagnostics. Reconsider deployment only after checking future outcomes, including shift lengths and mean selected entries.

## Private refresh

From the repository root with the 11A model and station bundle available locally, run the following commands. The first reproduces the table. The second is the repeatable refresh job.

```sh
python -m scripts.departures
python -m scripts.shadow_refresh
```

The job uses the existing MTA ingestion and validation code with 392 days of history. It renders a rolling fallback under ignored data/prospective/current, scores prior paired forecasts against complete local days and creates at most one successful paired issue per New York date in sequential runs. New controls are locally rendered profiles, unlike the initial December 27 capture from the public site. Each issue excludes today, verifies rolling probabilities and saves date-specific candidate and control arrays. If inference fails, the public planner remains independent.

Run the second command from a private scheduler after the Monday and Thursday refreshes. For example, with the project path and active environment configured locally, a cron entry is

```cron
30 12 * * 1,4 cd /path/to/mta-congestion && .venv/bin/python -B -m scripts.shadow_refresh
```

The public GitHub runner lacks the private model and persistent archive. No scheduler is installed by this branch. Keep a single writer. Per-issue scores.csv is atomically recomputed as outcomes arrive and may reflect revisions. Forecasts remain fixed. Once an issue starts before the 392-day cache window, its last score is retained. Do not pool overlapping issues as independent observations.
