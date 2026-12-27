"""Additional recommendation diagnostics and local prospective forecast capture."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from scripts.adaptive_report import decisions
from scripts.fit_operational import predict
from scripts.generate_forecast_tool import NY
from scripts.operational import Data, IDS, OUT, WORK, issues


def grids(fitted, matrix, base, support):
    models, name, iso = fitted
    predictions = iso.predict(predict(name, models[name], matrix))
    out = np.full((2,*support.shape),np.nan)
    out[0][support] = base
    out[1][support] = predictions
    return out


def diagnose(data, fitted):
    parts = []
    for days in issues("test"):
        x, base, _, mask, actual, _ = data.batch(days,14)
        control, candidate = grids(fitted,x,base,mask)
        a, old = decisions(actual,control)
        b, new = decisions(actual,candidate)
        common = mask & np.isfinite(actual) & np.isfinite(a) & np.isfinite(b)
        for label, group in [("extra",(old==0)&(new>0)), ("both",(old>0)&(new>0)),
                             ("dropped",(old>0)&(new==0))]:
            ix = common & group
            parts.append(dict(group=label, cases=ix.sum(), quieter=(b[ix]<actual[ix]).sum(),
                              fewer_than_control=(b[ix]<a[ix]).sum(), shift=new[ix].sum(),
                              difference=(b[ix]-a[ix]).sum(dtype=float),
                              small_gap=((np.abs(b[ix]-actual[ix]))<=5).sum()))
    pd.DataFrame(parts).groupby("group").sum().to_csv(OUT/"decision_counts.csv")


def shadow(data, fitted, folder):
    """Score future dates once, conditional on matching the captured live M0 profile."""
    now = datetime.now(timezone.utc)
    html = (folder/"forecast.html").read_bytes()
    record = json.loads((folder/"manifest.json").read_text())
    if record["sha256"] != sha256(html).hexdigest():
        raise ValueError("Archive hash mismatch")
    page = json.JSONDecoder().raw_decode(html.decode().split("const data = ",1)[1])[0]
    today = pd.Timestamp(now.astimezone(NY).date())
    if pd.Timestamp(record["first"]) != today+pd.Timedelta(days=1):
        raise ValueError("Only score a same-day capture")
    days = pd.date_range(today,record["last"])
    x, base, _, support = data.features(days,(today-pd.Timestamp(page["end"])).days)
    control, candidate = grids(fitted,x,base,support)
    slots = np.array([page["stations"][key]["slots"] for key in IDS])
    h, n = slots.transpose(2,0,1)
    rates = np.divide(h,n,out=np.full(h.shape,np.nan),where=n>=page["minimum"])
    for i,day in enumerate(days):
        info = page["days"][str(day.date())]
        expected = rates.reshape(len(IDS),7,24)[:,info["weekday"]].copy()
        expected[:,info["skip"]] = np.nan
        np.testing.assert_allclose(control[i],expected)
    with (folder/"shadow.npz").open("xb") as f:
        np.savez_compressed(f, captured=now.isoformat(), ids=IDS, dates=days[1:].to_numpy(),
                            control=control[1:], candidate=candidate[1:],
                            model_sha256=sha256((WORK/"models.joblib").read_bytes()).hexdigest())
    print("Archived",len(days)-1,"future days,",np.isfinite(candidate[1:]).sum(),"predictions")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture",type=Path)
    args = parser.parse_args()
    data = Data(2026)
    fitted = joblib.load(WORK/"models.joblib")
    if args.capture:
        shadow(data,fitted,args.capture)
    else:
        diagnose(data,fitted)
