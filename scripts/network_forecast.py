"""Private daily volume issue. No writes to the public visualizations directory."""
from datetime import datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import numpy as np
import pandas as pd
from xgboost import XGBRegressor

from scripts.fit_volume import predict
from scripts.prospective import Report
from scripts.update_planner import CACHE, NY, ROOT, check_feed, refresh
from scripts.volume import CACHE as MODELS, IDS, META, features
from scripts.volume_intervals import HERE, bounds, measures
from src.entries import grid, hourly
from src.writer import atomic_file

PRIVATE = ROOT/"data/prospective"
ARCHIVE = PRIVATE/"volume-v1"
STATE = PRIVATE/"current"
FIELDS = ["expected", "typical", "lower90", "upper90", "support", "age_days"]


def encode(data):
    return json.dumps(data, allow_nan=False, separators=(",", ":")).encode()


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def history(end):
    start = end-pd.Timedelta(days=363)
    stop = end+pd.Timedelta(days=1)
    frame = hourly(start.date(), stop.date(), CACHE)
    values = grid(frame, META.index, start, stop)[:, META["mode"] == "subway"]
    if not np.isfinite(values).any(axis=(1,2)).all() or np.nanmin(values)<0 or np.isinf(values).any():
        raise ValueError("Invalid or incomplete subway history")
    return values


def validate(values, mask):
    if values.shape != (*mask.shape,len(FIELDS)) or not mask.any():
        raise ValueError("Empty or malformed grid")
    if not np.isnan(values[~mask]).all():
        raise ValueError("Unsupported slot has data")
    cells = values[mask]
    if not np.isfinite(cells).all() or (cells < 0).any():
        raise ValueError("Invalid numeric forecast")
    p, _, lo, hi, n, age = cells.T
    if (lo>p).any() or (p>hi).any() or (n<20).any() or (n>52).any() or (age>363).any():
        raise ValueError("Invalid bounds or history support")


def forecast(entries, end, days):
    model_file = MODELS/"R6.ubj"
    calibration = HERE/"calibration.json"
    table = json.loads(calibration.read_text())
    if table["model_sha256"] != digest(model_file):
        raise ValueError("Calibration and model mismatch")
    model = XGBRegressor(n_jobs=4)
    model.load_model(model_file)
    x, mask, eligible = features(entries, end, days)
    p = predict("R6", x, {"R6":model}).astype(float)
    lo, hi = bounds(p, x.weekend, x.holiday, table)
    values = np.full((*mask.shape,len(FIELDS)), np.nan, dtype=np.float32)
    values[mask] = np.column_stack([p,x.R1,lo,hi,x.support,x.age])
    validate(values, mask)
    return values, dict(model_sha256=table["model_sha256"], calibration_sha256=digest(calibration),
                        eligible=eligible, supported=int(mask.sum()))


def day_bytes(values):
    """Station-major rows, with 24 local hours per station."""
    cells = values.reshape(-1,len(FIELDS))
    valid = np.isfinite(cells[:,0])
    rows = np.full(len(cells), None, dtype=object)
    # Mixed Python types keep integer bounds and support compact.
    rounded = np.round(cells[valid,:2].astype(float), 1).tolist()
    integers = cells[valid,2:].astype(int).tolist()
    for i, a, b in zip(np.flatnonzero(valid), rounded, integers):
        rows[i] = a+b
    return encode(rows.tolist())


def write_issue(folder, values, days, info):
    archive = folder/"forecast.npz"
    np.savez_compressed(archive, dates=days.to_numpy(), ids=IDS.to_numpy(dtype=str), values=values)
    stations = META.loc[IDS, ["name","borough","latitude","longitude"]].reset_index()
    if len(stations)!=424 or stations.isna().any().any() or not IDS.is_unique:
        raise ValueError("Invalid station metadata")
    files = {}
    for day, data in zip(days,values):
        key = day.date().isoformat()
        raw = day_bytes(data)
        file = folder/f"{key}.json"
        file.write_bytes(raw)
        files[key] = dict(bytes=len(raw), gzip=len(gzip.compress(raw, compresslevel=6, mtime=0)),
                          sha256=digest(file), supported=int(np.isfinite(data[:,:,0]).sum()))
    manifest = dict(**info, schema=1, timezone="America/New_York", fields=FIELDS,
                    stations=stations.to_dict("records"), days=files, archive_sha256=digest(archive))
    (folder/"manifest.json").write_bytes(encode(manifest))
    verify(folder)


def verify(folder):
    info = json.loads((folder/"manifest.json").read_bytes())
    dates = pd.date_range(info["first"], periods=90)
    if (info["schema"] != 1 or info["fields"] != FIELDS or
            list(info["days"]) != dates.strftime("%Y-%m-%d").tolist() or
            [s["id"] for s in info["stations"]] != list(IDS) or
            datetime.fromisoformat(info["issued"]).astimezone(NY).date() >= dates[0].date()):
        raise ValueError("Invalid issue metadata")
    path = folder/"forecast.npz"
    if digest(path) != info["archive_sha256"]:
        raise ValueError("Archive checksum mismatch")
    with np.load(path, allow_pickle=False) as saved:
        values = saved["values"]
        if not np.array_equal(saved["ids"],IDS) or not dates.equals(pd.DatetimeIndex(saved["dates"])):
            raise ValueError("Forecast identity mismatch")
    if values.shape != (90,len(IDS),24,len(FIELDS)):
        raise ValueError("Invalid archive shape")
    mask = np.isfinite(values[...,0])
    validate(values,mask)
    if info["supported"] != mask.sum():
        raise ValueError("Coverage mismatch")
    for i,(day,record) in enumerate(info["days"].items()):
        path = folder/f"{day}.json"
        if (digest(path) != record["sha256"] or record["supported"] != mask[i].sum()
                or path.read_bytes() != day_bytes(values[i])):
            raise ValueError(f"Invalid daily payload {day}")
    return info


def score_issue(folder, entries, end, report=None):
    """Recompute matched outcomes only for days reported in the current snapshot."""
    info = json.loads((folder/"manifest.json").read_bytes())
    first = pd.Timestamp(info["first"])
    start = end-pd.Timedelta(days=len(entries)-1)
    if first > end or first < start:
        return None
    path = folder/"forecast.npz"
    if digest(path) != info["archive_sha256"]:
        raise ValueError("Archive checksum mismatch")
    with np.load(path, allow_pickle=False) as saved:
        dates = pd.DatetimeIndex(saved["dates"])
        if (not np.array_equal(saved["ids"], IDS) or
                not dates.equals(pd.date_range(first, periods=90)) or
                datetime.fromisoformat(info["issued"]).astimezone(NY).date() >= first.date()):
            raise ValueError("Invalid forecast identity")
        n = min(90, (end-first).days+1)
        values = saved["values"][:n]
    i = (first-start).days
    actual = entries[i:i+n]
    observed = np.isfinite(actual) & np.isfinite(values[...,0])
    if not observed.any():
        if report is not None:
            report.seen.update(dates[:n])
        return None
    y = actual[observed].astype(float)
    p, typical, lo, hi, _, _ = values[observed].astype(float).T
    hit, _, _, width, score = measures(y, lo, hi)
    if report is not None:
        if (folder.name != str((first-pd.Timedelta(days=1)).date()) or
                datetime.fromisoformat(info["issued"]).astimezone(NY).date().isoformat() != folder.name):
            raise ValueError("Unexpected issue date")
        validate(values, np.isfinite(values[..., 0]))
        report.add(folder.name, dates[:n], observed, y, p, typical, hit, width,
                   META.loc[IDS, "borough"].to_numpy())
    error = abs(p-y)
    return dict(issue=folder.name, through=str(dates[n-1].date()), days=n, rows=len(y),
                mae=error.mean(), typical_wape=abs(typical-y).sum()/y.sum() if y.sum() else None,
                typical_mae=abs(typical-y).mean(),
                wape=error.sum()/y.sum() if y.sum() else None,
                coverage=hit.mean(), width=width.mean(), interval_score=score.mean())


def update_scores(entries, end):
    report = Report()
    for folder in sorted(ARCHIVE.glob("????-??-??"), reverse=True):
        result = score_issue(folder, entries, end, report)
        if result:
            with atomic_file(ARCHIVE/"scores"/f"{folder.name}.json") as tmp:
                tmp.write_bytes(encode(result))
    with atomic_file(ARCHIVE/"performance.md") as tmp:
        tmp.write_text(report.markdown(end.date()))


def run():
    start = perf_counter()
    refresh(STATE, extra_days=28)
    state = json.loads((STATE/"planner_state.json").read_text())
    now = datetime.now(NY)
    check_feed(now, datetime.fromisoformat(state["through"]), {})
    end = pd.Timestamp(state["profile"]["end"])
    first = pd.Timestamp(now.date())+pd.Timedelta(days=1)
    if not 1 <= (first-end).days <= 21:
        raise ValueError("Cutoff outside forecast delay range")
    days = pd.date_range(first, periods=90)
    folder = ARCHIVE/now.date().isoformat()
    ARCHIVE.mkdir(exist_ok=True, parents=True)
    loaded = perf_counter()
    entries = history(end)
    ready = perf_counter()
    if not folder.exists():
        values, info = forecast(entries, end, days)
        predicted = perf_counter()
        info.update(issued=now.isoformat(), first=str(first.date()), cutoff=str(end.date()),
                    through=state["through"], updated=state["updated"])
        with TemporaryDirectory(dir=ARCHIVE) as temp:
            stage = Path(temp)/"issue"
            stage.mkdir()
            write_issue(stage,values,days,info)
            if datetime.now(NY).date() != now.date():
                raise ValueError("Crossed midnight, retry")
            stage.rename(folder)
        print(dict(refresh=loaded-start, history=ready-loaded, inference=predicted-ready,
                   package_and_verify=perf_counter()-predicted))
    else:
        verify(folder)
        print("Reusing validated issue",folder.name)
    with atomic_file(ARCHIVE/"latest.json") as tmp:
        tmp.write_bytes(encode(dict(issue=folder.name, sha256=digest(folder/"manifest.json"))))
    update_scores(entries,end)
    print("Ready",folder.name)


if __name__ == "__main__":
    run()
