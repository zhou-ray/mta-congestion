"""Measure retrospective monthly scoring without retaining the evaluation matrix."""
import json
import sys
from time import perf_counter

from src.dataset import EVALUATION, batches
from src.model import FEATURE_COLS, load_bundle


def benchmark():
    start = perf_counter()
    fitted = load_bundle()
    total = largest = 0
    seconds = 0
    for frame in batches(EVALUATION, fitted["stations"], fitted["thresholds"]):
        x = frame[FEATURE_COLS]
        tick = perf_counter()
        probabilities = fitted["model"].predict_proba(x)
        seconds += perf_counter() - tick
        total += len(probabilities)
        largest = max(largest, len(frame))
    if not total:
        raise ValueError("No evaluation data")
    result = dict(rows=total, largest_batch=largest, prediction_seconds=round(seconds, 4),
                  pipeline_seconds=round(perf_counter() - start, 3))
    if sys.platform in ("darwin", "linux"):
        import resource
        result["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (
            1 if sys.platform == "darwin" else 1024)
    return result


if __name__ == "__main__":
    print(json.dumps(benchmark(), indent=2))
