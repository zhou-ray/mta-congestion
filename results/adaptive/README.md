# Sprint 10A · How much history should the planner use?

**Recommend the unweighted rolling 52-week profile (M2) for a production trial.** It improved probability accuracy without changing the ±2-hour decision rule. The practical improvement in suggested hours was small. Sprint 10B adopted M2 for the [public planner](https://zhou-ray.github.io/mta-congestion/visualizations/forecast.html).

![Seven matched planners](comparison.png)

## Main result

Under a 14-day publication delay, 8,651,797 of 8,733,511 observed station-hour × issuance pairs had predictions from all seven methods. Forecasts issued on different dates can refer to the same departure. These are neither unique station-hours nor passenger trips.

| Metric | Fixed 2025 | Rolling 52 weeks |
|---|---:|---:|
| Brier score ↓ | 0.05839 | **0.05469** |
| ROC-AUC ↑ | 0.97152 | **0.97467** |
| Average precision ↑ | 0.92644 | **0.93336** |
| Log loss ↓ | 0.24675 | **0.22138** |
| Ten-bin calibration error ↓ | 1.76 pp | **1.25 pp** |
| Individual coverage | 99.929% | 99.961% |
| Changed departure | 44.18% | 44.50% |
| Measurable changed pairs | 3,814,469 | 3,842,465 |
| Fewer observed entries among those pairs | 89.81% | 89.90% |
| Median entry reduction | 89 | 89 |
| Median percentage reduction | 31.52% | 31.63% |
| Mean shift when changed | 1.624 h | 1.626 h |
| Mean regret in entries | 51.51 | 51.20 |

The Brier reduction was **6.34%**. Rolling minus fixed was −0.00370, with a paired 95% bootstrap interval of −0.00451 to −0.00288. On 8,636,607 cases with observable choices across all methods, including unchanged departures, M2 selected hours averaging 0.31 fewer entries than M0 (interval −0.40 to −0.22). This is a modest absolute difference. Station entries do not measure train occupancy or individual benefit.

[All metrics](scores.csv) · [Paired intervals](intervals.csv) · [Segment Brier scores](segments.csv)

![Monthly and forecast horizon comparison](horizons.png)

M2 lowered Brier in every month and every forecast horizon, including days 61–90 (0.0593 to 0.0561). It also improved both demand-change groups and every station-volume quartile. Holidays remained difficult (0.1333 versus 0.0519 on ordinary dates for M2). The direction persisted at 7 days of publication delay (0.05841 to 0.05454, approximately) and 21 days (0.05840 to 0.05490). Each delay has its own common set. Restricting matching to M0 and M2 alone gives 8,726,737 cases and a similar result (0.05813 to 0.05447).

## What did not transfer

- **Recency weights.** The [2025 selection](selection.csv) favored 52 weeks with a 13-week half-life and Jeffreys smoothing (M6). Its 2026 Brier was 0.05592, better than fixed but worse than plain rolling. The 26-week candidate failed the coverage screen in both years. It remains in the tables for diagnosis.
- **Smoothing and recommendations.** Jeffreys smoothing on rolling history (M5) improved log loss to 0.18129. It also recommended changes in 54.71% of cases, with only 77.86% quieter. The [post-selection check](support.csv) found 878,833 additional measurable changes compared with M2. Of these, 878,760 started at an unsmoothed zero rate. With zero hits, Jeffreys assigns 0.5/(n+1), so hours with more observations appear preferable even when both raw rates are zero. Just 25.1% of the extra suggestions had fewer entries. Keep any future probability smoothing separate from the decision rule.

## Design and limitations

The [protocol](protocol.md) was committed at d580488. Configuration choices were frozen at 24cad02 before 2026 scoring. We used the [Sprint 7 snapshot](../snapshot/README.md), excluding ambiguous and nonexistent local hours. We matched all 71,904 fixed planner slots to the saved 2025 counts. New York holiday labels use the holidays package. Volume quartiles use 2023 station tiers. Change means the largest quarter by absolute difference in observed mean hourly entries between 2024 and 2025.

- Issue every 30 days from February 1, with up to 90 days per issue (11 issues in 2026). A day-1 request is made at midnight. Later issues have shorter horizons. The delay is an assumed data embargo. Original publication vintages are unavailable. Earlier sprints inspected these dates.
- Each cell is a station × weekday × hour with 20 or more observations. The target is entry volume reaching the fixed 2023 station threshold. A 52-week window uses 364 calendar days through the cutoff. Monthly and horizon scores pool predictions. Horizon indices 0–3 correspond to days 1–7, 8–30, 31–60 and 61–90.
- Weight observations by 2 raised to minus weeks of age divided by half-life. Normalize within each slot to the observed count. Add pseudo-counts (busy, total) of (1, 2) for Laplace, (0.5, 1) for Jeffreys or (twice the station rate, 2) for the station prior. The station rate uses the same window.
- Every method uses its own available alternatives and the same closest-then-earlier tie rule. Regret is the excess over the quietest observed hour within two hours on the same day, including the requested hour. Recommendation success has method-specific denominators. The paired comparison uses the same cases for every method. Missing outcomes remain unknown.
- Resample seven-day target blocks starting February 1, preserving station dependence and repeated forecasts of each departure. Intervals use 5,000 draws (seed 42). They do not account for longer dependencies or multiple comparisons. M2 is a recommendation based on these retrospective results. A future confirmation period is still needed.

## Engineering and reproduction

[Local benchmarks](costs.csv) use the November 28 issue in separate macOS processes. M2 processed 3,668,793 station-hours in 9.54 seconds including local Parquet reads and JSON encoding, with about 1.10 GB peak RSS. Its illustrative probability/count table was 798 kB versus 801 kB fixed. These single runs exclude networking, workflow setup and deployment. The existing static lookup still needs just one cell per request. The rolling method can reuse integer hit/count pairs. A January refresh needs part of the previous calendar year's data.

From the project root with the frozen research partitions, bundle and pinned dependencies, run these commands in order. The first writes the 2025 selection. The second reads those choices and regenerates the 2026 scores. Intermediate arrays stay under ignored data/cache/adaptive. Only plotting and tests work without the private local inputs.

    python -m scripts.adaptive
    python -m scripts.adaptive_report
    python -m scripts.adaptive_checks
    python -m scripts.adaptive_cost
    python -m scripts.plot_adaptive
    python -m unittest discover -s tests
