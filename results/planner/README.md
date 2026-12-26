# Planning with delayed ridership data

The [MTA catalog](https://data.ny.gov/Transportation/MTA-Subway-Hourly-Ridership-Beginning-2025/5wq4-mkjj) lists a weekly posting frequency. At 06:22 UTC on December 26, 2026, the [latest hour](https://data.ny.gov/resource/5wq4-mkjj.json?$select=transit_timestamp&$order=transit_timestamp%20DESC&$limit=1) was December 16 at 23:00 New York time. The [row update metadata](https://data.ny.gov/api/views/5wq4-mkjj.json) showed December 23 at 16:57 UTC. The newest hour was nine days old at the check. The gap between hour start and latest update was six days and thirteen hours. This snapshot cannot establish first publication of individual rows or the typical delay.

The retrospective classifier requires the preceding hour's entries. The weekly feed cannot reliably supply them. The planning page instead shows a historical fraction for the requested station, weekday and New York departure hour. It has no two-hour shift. High demand means entries reached the station's fixed 2023 80th percentile. The reference year is 2025, the last full year in the local snapshot. The planner omits ambiguous and nonexistent hours and requires 20 comparable observations. Days with the same weekday share a profile. Holidays, disruptions and changes in service can make a particular date different.

## Historical replay

The [replay](backtest.json) applied frozen 2024 frequencies to four consecutive 90-day windows from February 1, 2025 through January 26, 2026. We allowed January for publication. The snapshot includes later revisions. Without archived publication vintages, this remains a simulation.

Of 3,601,526 observed station-hours, 1,443 lacked sufficient history. The remaining 3,600,083 scored 0.9627 ROC-AUC and 0.0668 Brier. The mean historical rate was 20.70% versus 25.23% observed. The separate 2025 profile used in the rebuilt page scored 0.9720 ROC-AUC on 3,210,970 eligible observations from February 1 through December 16, 2026. The two periods overlap and should not be pooled.

## Departure suggestions

The planner selects the lowest historical frequency within two hours on the same day, preferring closer then earlier hours when tied. It changed the departure in 1,468,726 cases. Both hours were observed in 1,465,946 pairs, with fewer entries in 1,323,501 (90.3%) and equal counts in 7,855. Comparisons overlap. They measure station entries and cannot establish passenger benefit.

## Reproduction

    python -m scripts.forecast --year 2025
    python -m scripts.generate_forecast_tool
    python -m scripts.backtest_planner

The legacy replay files and [original report](https://github.com/zhou-ray/mta-congestion/blob/7a1f20f/results/planner/README.md) use the prior snapshot.
