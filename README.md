# MTA Subway Congestion Forecasting

Station-level ridership classification and a separate 90-day planning demo. The historical classifier targets high ridership two hours ahead. The planner uses historical patterns.

**Retrospective result** — ROC-AUC 0.9711 and average precision 0.9262 across 4,157,302 eligible station-hours. Scores overestimate congestion risk. The 90-day planner uses a separate model and has no equivalent evaluation. [Experiment and historical replays](results/retrospective/README.md)

## Model diagnostics

![Two-hour model diagnostics](results/retrospective/diagnostics.png)

## Live Tools

- **[Station Busyness Planner](https://zhou-ray.github.io/mta-congestion/visualizations/forecast.html)** — 90-day busyness forecast for any of 428 stations. Updated weekly via GitHub Actions.
- **[Interactive Congestion Map](https://zhou-ray.github.io/mta-congestion/visualizations/map.html)** — all 428 stations colored by congestion rate, drift, or model AUC. Filter by borough, tier, or train line.
- **[Congestion Animation](https://zhou-ray.github.io/mta-congestion/visualizations/animation.html)** — hourly ridership animated across the system for a typical weekday or a specific week.

---

## Problem

NYC subway congestion is difficult to anticipate. Commuters have no reliable way to know whether a station will be overcrowded 2 hours from now. This project builds a binary classifier that predicts whether a given station will exceed its historical 80th percentile ridership threshold 2 hours ahead, using only information available at prediction time.

---

## Data

- **Source:** MTA Subway Hourly Ridership via NYC Open Data (SODA API)
- **Historical dataset:** 2020–2024 available, default backfill covers 2023–2024
- **Current dataset:** 2025+, updated incrementally
- **Coverage:** 428 distinct complex IDs across subway, tram and Staten Island Railway records
- **Granularity:** Hourly turnstile entries per station per payment method

---

## Architecture

```
SODA API
   ↓
Incremental Ingestion (watermark-based)
   ↓
Partitioned Parquet Storage (year/month)
   ↓
DuckDB Query Layer
   ↓
Feature Engineering
   ↓
XGBoost Global Model
   ↓
Retrospective two-hour evaluation
```

**Storage:** DuckDB reads Hive-partitioned monthly Parquet files. Ingestion validates and replaces complete months. See [refresh policy](DATA.md).

**Processing:** Ingestion works one month at a time. Training currently concatenates monthly feature frames.

---

## Features

**Time features (17)**
Hour, day of week, month, week of year, weekend flag, shoulder day flag (Mon/Fri), one-hot day encoding, cyclical sin/cos encoding for hour and month. Cyclical encoding ensures the model understands hour 23 and hour 0 are adjacent rather than 23 units apart.

**Lag features (6)**
Station lags use exact elapsed times of 1, 24 and 168 hours. Rolling means cover the preceding 24 and 168 hours, with standard deviation over 24 hours. See [time and split rules](DATA.md#retrospective-classifier) for missing observations and daylight saving.

**Holiday features (6)**
Federal holidays, holiday eve, day after holiday, NYC Marathon (first Sunday of November), Thanksgiving Eve, pre-Thanksgiving Saturday. NYC-specific events added beyond the federal calendar to capture local transit patterns.

**Station features (11)**
Number of lines serving the station (extracted from station name), terminal flag, average ridership, standard deviation, max ridership, station tier (quartile-based), borough one-hot encoding. These give the global model a fingerprint of each station without one-hot encoding 428 station names.

---

## Target Variable

Binary classification: `is_congested = 1` if ridership 2 hours ahead reaches or exceeds the station's 80th percentile threshold.

- **Per-station threshold** normalizes for scale differences across stations
- **Threshold computed on training data only** to prevent label leakage
- **Horizon = 2 hours** — tested horizon=1 (marginal improvement) but chose horizon=2 for practical usefulness

---

## Model

**Algorithm:** XGBoost binary classifier

**Why XGBoost:** Gradient boosted trees consistently outperform linear models on tabular data, handle mixed feature types natively, provide feature importance, and are industry standard for this problem type.

**Configuration:**
- n_estimators: 500
- learning_rate: 0.05
- max_depth: 6
- subsample: 0.8
- colsample_bytree: 0.8
- scale_pos_weight: auto (handles 80/20 class imbalance)
- early_stopping_rounds: 20

## Training and evaluation

We fitted the classifier on 2023 data and used 2024 for early stopping. The previously inspected evaluation period runs from January 2025 through March 2, 2026. At a score above 0.5, precision was 77.7%, recall 89.6% and F1 83.2%. Mean score was 30.4% against an observed high-demand rate of 25.4%. The historical experiment assumes recent hourly ridership is available at prediction time.

[Results and reproducibility](results/retrospective/README.md) include the two earlier evaluations, the confusion matrix, calibration and geographic breakdowns. Earlier figures in visualizations/ and saved notebook output predate this experiment.

---

## Station Busyness Planner

The [forecast tool](https://zhou-ray.github.io/mta-congestion/visualizations/forecast.html) provides a 90-day busyness forecast for any station. Search for your station, select a travel time, and see predicted busyness for the next 14 days with a full 24-hour hourly breakdown.

**Note:** Busyness is relative to each station's historical volume, not absolute crowding. A station showing "busier than usual" at 8am may have fewer total riders than a quieter major hub — the forecast reflects how busy the station is compared to its own typical pattern.

**Line filter note:** The line filter shows stations served by a selected train line, but ridership figures represent total station entries across all lines. The MTA dataset captures turnstile entries per station, not per train, so per-line ridership breakdown is not possible with this data source.

The forecast is regenerated weekly via GitHub Actions using the trained model and precomputed historical averages as lag feature proxies.

---

## Setup

### System dependencies

```bash
# Mac only
brew install libomp
```

### Python environment

```bash
git clone https://github.com/zhou-ray/mta-congestion.git
cd mta-congestion
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Environment variables

```bash
cp .env.example .env
# Add your Socrata API token — get one free at data.ny.gov
```

---

## Running the Pipeline

### Backfill historical data (2023-2024)

```bash
PYTHONPATH=. python scripts/backfill.py
```

### Ingest 2025+ data

```bash
PYTHONPATH=. python scripts/ingest_2025.py
```

### Train the model

```bash
# Writes data/models/retrospective.pkl for evaluation only
python -m scripts.experiment train
```

### Evaluate on 2025+ data

```bash
python -m scripts.experiment evaluate_2025
```

### Generate visualizations

```bash
PYTHONPATH=. python scripts/visualizations.py
PYTHONPATH=. python scripts/generate_map.py
PYTHONPATH=. python scripts/generate_animation.py
```

### Generate forecast tool

```bash
PYTHONPATH=. python scripts/forecast.py
PYTHONPATH=. python scripts/generate_forecast_tool.py
```

---

## Data Notes

**Line filter:** The line filter in the interactive tools shows stations served by a selected train line, but ridership figures represent total station entries — not ridership attributed to that specific line. The MTA hourly ridership dataset captures station entries, not individual train boardings.

**Station name changes:** The 2025+ dataset uses updated station naming conventions for some stations (dash separators instead of slash, reordered line letters). The pipeline joins on stable station complex IDs.

---

## Known Limitations

- **Rare events** — Events occurring 1-2 times per year provide insufficient training signal. External event data would address this.
- **Ridership trend drift** — The model is trained on 2023 baselines. As ridership continues to grow, periodic retraining is recommended.
- **No real-time inference** — The pipeline is batch-oriented. Real-time prediction would require a serving layer and streaming feature computation.
- **Station entries not train boardings** — The dataset captures turnstile entries per station, not per train. Multi-line stations aggregate ridership across all lines.
- **Forecast uses historical averages as lag proxies** — Future predictions use 2023 average ridership patterns as stand-ins for actual future lag values. Its accuracy requires a separate backtest.

---

## Project Structure

```
mta-congestion/
├── scripts/
│   ├── backfill.py              # Historical data ingestion (2023-2024)
│   ├── ingest_2025.py           # Incremental 2025+ ingestion
│   ├── train.py                 # Model training pipeline
│   ├── evaluate_2025.py         # Final evaluation on unseen data
│   ├── forecast.py              # Precompute 90-day station forecasts
│   ├── visualizations.py        # Static charts and data exports
│   ├── generate_map.py          # Interactive station map
│   ├── generate_animation.py    # Congestion animation
│   └── generate_forecast_tool.py # Station busyness planner
├── src/
│   ├── config.py                # Environment and path configuration
│   ├── fetcher.py               # SODA API pagination and cleaning
│   ├── writer.py                # Parquet writing and watermark management
│   ├── query.py                 # DuckDB query layer
│   ├── features.py              # Feature engineering
│   ├── station_features.py      # Static station-level features
│   └── model.py                 # XGBoost training and evaluation
├── notebooks/
│   └── exploration.ipynb
├── data/
│   ├── raw/                     # Partitioned Parquet files (gitignored)
│   ├── cache/                   # Watermark (gitignored)
│   ├── models/                  # Saved model and thresholds
│   ├── lag_lookup.json          # Precomputed lag averages for forecast
│   └── station_features.json    # Precomputed station features for forecast
├── visualizations/              # Generated charts and interactive tools
├── .github/
│   └── workflows/
│       └── update_forecast.yml  # Weekly forecast regeneration
├── requirements.txt
└── .env.example
```

---

See [data integrity notes](DATA.md) for snapshot differences and feature eligibility rules.
