import pandas as pd
import numpy as np
import holidays

def add_time_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Extract time-based features from transit_timestamp.
    Input df should have transit_timestamp as a datetime column.
    """
    df = df.copy()
    
    dt = df['transit_timestamp']
    
    # Basic time features
    df['hour'] = dt.dt.hour
    df['day_of_week'] = dt.dt.dayofweek  # 0=Monday, 6=Sunday
    df['month'] = dt.dt.month
    df['week_of_year'] = dt.dt.isocalendar().week.astype(int)
    df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
    
    # Shoulder days — Monday and Friday behave differently
    df['is_shoulder_day'] = df['day_of_week'].isin([0, 4]).astype(int)
    
    # One-hot encode day of week
    for i, day in enumerate(['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']):
        df[f'day_{day}'] = (df['day_of_week'] == i).astype(int)
    
    # Cyclical encoding for hour and month
    # This tells the model that hour 23 and hour 0 are adjacent
    df['hour_sin'] = np.sin(2 * np.pi * df['hour'] / 24)
    df['hour_cos'] = np.cos(2 * np.pi * df['hour'] / 24)
    df['month_sin'] = np.sin(2 * np.pi * df['month'] / 12)
    df['month_cos'] = np.cos(2 * np.pi * df['month'] / 12)
    
    return df

STATION = "station_complex_id"
TIME = "transit_timestamp"
ZONE = "America/New_York"
HISTORY = ["lag_1", "lag_24", "lag_168", "roll_mean_24", "roll_mean_168", "roll_std_24"]


def elapsed_index(df, station_col):
    """Local feed timestamps cannot identify either occurrence of a repeated hour."""
    utc = df[TIME].dt.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").dt.tz_convert("UTC")
    valid = utc.notna()
    frame = df.loc[valid].copy()
    frame.index = pd.MultiIndex.from_arrays([frame[station_col], utc[valid]], names=["id", "utc"])
    if not frame.index.is_unique:
        raise ValueError("Duplicate station-hour")
    return frame.sort_index()


def lookup(frame, offset):
    keys = pd.MultiIndex.from_arrays([frame.index.get_level_values("id"),
                                      frame.index.get_level_values("utc") + pd.Timedelta(hours=offset)])
    return frame["ridership"].reindex(keys).to_numpy()


def add_lag_features(df, station_col=STATION):
    frame = elapsed_index(df, station_col)
    for hours in (1, 24, 168):
        frame[f"lag_{hours}"] = lookup(frame, -hours)
    history = frame["ridership"].reset_index("id").groupby("id", sort=False)["ridership"]
    for hours in (24, 168):
        window = history.rolling(f"{hours}h", min_periods=hours // 2, closed="left")
        frame[f"roll_mean_{hours}"] = window.mean()
        if hours == 24:
            frame["roll_std_24"] = window.std()
    return frame.reset_index(drop=True)


def drop_nulls(df):
    return df.dropna(subset=HISTORY).reset_index(drop=True)


def add_congestion_label(df, horizon=2, station_col=STATION, precomputed_thresholds=None):
    """Pass the complete observation series, before filtering missing lag features."""
    if horizon <= 0 or precomputed_thresholds is None:
        raise ValueError("Provide a positive horizon and training thresholds")
    frame = elapsed_index(df, station_col)
    cutoff = frame[station_col].map(precomputed_thresholds)
    if cutoff.isna().any():
        raise ValueError("Missing congestion thresholds for station IDs")
    future = lookup(frame, horizon)
    target = frame.index.get_level_values("utc") + pd.Timedelta(hours=horizon)
    frame["target_timestamp"] = target.tz_convert(ZONE).tz_localize(None)
    frame["is_congested"] = (future >= cutoff).astype("int8")
    return frame.loc[pd.notna(future)].reset_index(drop=True)


def add_holiday_features(df):
    dates = df[TIME].dt.normalize()
    years = range(dates.min().year - 1, dates.max().year + 2)
    calendar = pd.to_datetime(list(holidays.US(subdiv="NY", years=years)))
    for name, offset in [("is_holiday", 0), ("is_holiday_eve", -1), ("is_holiday_next", 1)]:
        df[name] = dates.isin(calendar + pd.Timedelta(days=offset)).astype("int8")
    november = dates.dt.month == 11
    day = dates.dt.day
    weekday = dates.dt.weekday
    df["is_nyc_marathon"] = (november & (weekday == 6) & (day <= 7)).astype("int8")
    df["is_thanksgiving_eve"] = (november & (weekday == 2) & day.between(21, 27)).astype("int8")
    df["is_pre_thanksgiving_saturday"] = (november & (weekday == 5) & day.between(17, 23)).astype("int8")
    return df
