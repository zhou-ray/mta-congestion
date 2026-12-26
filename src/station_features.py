import pandas as pd
import re
from src.query import get_connection


def extract_num_lines(station_name: str) -> int:
    """
    Extract number of lines serving a station from its name.
    e.g. 'Grand Central-42 St (S,4,5,6,7)' -> 5
    """
    # Find all parenthetical groups and count comma-separated entries
    matches = re.findall(r'\(([^)]+)\)', station_name)
    if not matches:
        return 1
    # Flatten all line letters across all parenthetical groups
    lines = []
    for match in matches:
        lines.extend([l.strip() for l in match.split(',')])
    return len(lines)


def get_terminal_stations() -> set:
    """
    Return a set of known NYC subway terminal station names.
    These are endpoints where trains turn around.
    """
    return {
        'Flushing-Main St (7)',
        'Inwood-207 St (A)',
        'Far Rockaway-Mott Av (A)',
        'Rockaway Park-Beach 116 St (A,S)',
        'Pelham Bay Park (6)',
        'Wakefield-241 St (2)',
        'Flatbush Av-Brooklyn College (2,5)',
        'New Utrecht Av (N)/62 St (D)',
        'Bay Ridge-95 St (R)',
        'Coney Island-Stillwell Av (D,F,N,Q)',
        '8 Av (L)',
        'Canarsie-Rockaway Pkwy (L)',
        'Jamaica-179 St (F)',
        'Jamaica Center-Parsons/Archer (E,J,Z)',
        'Norwood-205 St (D)',
        'New Lots Av (3)',
        'Eastchester-Dyre Av (5)',
        'Nereid Av (2,5)',
        'Woodlawn (4)',
        'Ozone Park-Lefferts Blvd (A)',
        'Howard Beach-JFK Airport (A)',
        'Forest Hills-71 Av (E,F,M,R)',
        'Jamaica-Van Wyck (E)',
    }


TRAIN = ("2023-01-01", "2024-01-01")


def build_station_features():
    """Read the legacy public planner metadata, never used for classifier fitting."""
    import json
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "data/station_features.json"
    return pd.DataFrame(json.loads(path.read_text()))


def fit_station_features():
    """Fit station attributes and 80th percentiles only on 2023 observations."""
    # Missing spring hours and ambiguous fall hours have no unique UTC instant.
    from src.features import ZONE
    hours = pd.date_range(*TRAIN, freq="h", inclusive="left")
    invalid = hours[hours.tz_localize(ZONE, ambiguous="NaT", nonexistent="NaT").isna()]
    conn = get_connection()
    # Get base station info and historical ridership stats
    station_df = conn.execute("""
        SELECT
            arg_max(station_complex, transit_timestamp) AS station_complex,
            station_complex_id,
            borough,
            AVG(hourly_ridership) as avg_ridership,
            STDDEV(hourly_ridership) as std_ridership,
            MAX(hourly_ridership) as max_ridership,
            quantile_cont(hourly_ridership, 0.8) AS cutoff
        FROM (
            SELECT
                any_value(station_complex) AS station_complex,
                station_complex_id,
                borough,
                transit_timestamp,
                SUM(ridership) as hourly_ridership
            FROM ridership
            WHERE transit_timestamp >= ? AND transit_timestamp < ?
              AND transit_timestamp NOT IN (SELECT unnest(?))
            GROUP BY station_complex_id, borough, transit_timestamp
        ) hourly
        GROUP BY station_complex_id, borough
    """, [*TRAIN, invalid.to_pydatetime().tolist()]).df()

    # Extract number of lines from station name
    station_df['num_lines'] = station_df['station_complex'].apply(extract_num_lines)

    # Terminal station flag
    terminals = get_terminal_stations()
    station_df['is_terminal'] = station_df['station_complex'].apply(
        lambda x: 1 if any(t.lower() in x.lower() for t in terminals) else 0
    )

    # Borough one-hot encoding
    for borough in ['Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island']:
        col = 'borough_' + borough.lower().replace(' ', '_')
        station_df[col] = (station_df['borough'] == borough).astype(int)

    # Station size tier based on avg ridership
    # This gives the model a coarse categorical sense of station scale
    station_df['station_tier'] = pd.qcut(
        station_df['avg_ridership'],
        q=4,
        labels=[1, 2, 3, 4]  # 1=smallest, 4=largest
    ).astype(int)

    thresholds = dict(zip(station_df.station_complex_id, station_df.pop("cutoff")))
    return station_df, thresholds


def merge_station_features(df: pd.DataFrame, station_df: pd.DataFrame) -> pd.DataFrame:
    """Merge station features into a ridership DataFrame."""
    feature_cols = [
        'station_complex_id', 'num_lines', 'is_terminal',
        'avg_ridership', 'std_ridership', 'max_ridership',
        'station_tier',
        'borough_manhattan', 'borough_brooklyn', 'borough_queens',
        'borough_bronx', 'borough_staten_island'
    ]
    if not df['station_complex_id'].isin(station_df['station_complex_id']).all():
        raise ValueError("Unknown station ID in hourly data")
    return df.merge(station_df[feature_cols], on='station_complex_id', how='left', validate='many_to_one')
