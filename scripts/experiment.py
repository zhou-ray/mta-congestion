"""Run training or evaluation in a fresh process and record inputs and resources."""
import argparse
import hashlib
import json
import platform
import runpy
import subprocess
import sys
import time
from importlib.metadata import version
from pathlib import Path

from src.config import PROJECT_ROOT, RAW_DATA_PATH


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def manifest():
    from src.dataset import TRAIN, VALIDATION, EVALUATION
    from src.model import BUNDLE, FEATURE_COLS, MODELS_PATH, load_bundle

    root = Path(RAW_DATA_PATH)
    files = {p.relative_to(root).as_posix(): digest(p) for p in sorted(root.rglob("*.parquet"))}
    model = load_bundle()["model"]
    params = {k: v for k, v in model.get_params().items() if v is not None and k != "missing"}
    return dict(python=platform.python_version(),
                packages={k: version(k) for k in ("duckdb", "pandas", "numpy", "xgboost",
                                                  "holidays", "scikit-learn")},
                periods=dict(train=TRAIN, validation=VALIDATION, evaluation=EVALUATION),
                parquet_sha256=files, bundle_sha256=digest(Path(MODELS_PATH) / BUNDLE),
                features=FEATURE_COLS, parameters=params,
                best_iteration=model.best_iteration, validation_logloss=model.best_score)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["train", "evaluate_2025"])
    stage = parser.parse_args().stage
    root = Path(PROJECT_ROOT)
    out = root / "results" / "retrospective"
    out.mkdir(parents=True, exist_ok=True)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if stage == "evaluate_2025":
        expected = json.loads((out / "manifest.json").read_text())
        current = manifest()
        for key in ("parquet_sha256", "bundle_sha256", "features"):
            if current[key] != expected[key]:
                raise ValueError(f"{key} differs from the recorded training run. Check snapshot and bundle.")
    start = time.monotonic()
    runpy.run_module(f"scripts.{stage}", run_name="__main__")
    timing = dict(seconds=time.monotonic() - start, commit=commit)
    if sys.platform in ("darwin", "linux"):
        import resource
        timing["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (
            1 if sys.platform == "darwin" else 1024)
    (out / f"{stage}.json").write_text(json.dumps(timing, indent=2) + "\n")
    if stage == "train":
        (out / "manifest.json").write_text(json.dumps(manifest(), indent=2, allow_nan=False) + "\n")
