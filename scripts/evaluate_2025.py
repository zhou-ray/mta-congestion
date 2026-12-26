"""Score the retrospective classifier on available observations from 2025 onward."""
from src.dataset import EVALUATION, dataset
from src.model import evaluate, load_bundle, prepare_features


if __name__ == "__main__":
    bundle = load_bundle()
    frame = dataset(EVALUATION, bundle["stations"], bundle["thresholds"])
    print(f"{len(frame):,} rows, {frame.station_complex_id.nunique()} stations")
    print(f"Origins from {frame.transit_timestamp.min()} through {frame.transit_timestamp.max()}")
    print(f"Congestion rate {frame.is_congested.mean():.1%}")
    evaluate(bundle["model"], *prepare_features(frame))
