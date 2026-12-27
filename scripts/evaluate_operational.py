"""Replay locked Sprint 11A candidates on the planner's supported grid."""
from collections import defaultdict
import gzip
import json
from time import perf_counter

import joblib
import numpy as np
import pandas as pd

from scripts.adaptive_report import decisions, intervals, oracle
from scripts.benchmark_models import measure
from scripts.fit_operational import predict
from scripts.operational import Data, OUT, WORK, holiday_flags, issues

NAMES = ["M0","M1","M2","M3","M4","M5"]


def payload(p):
    # Decimal probabilities only, in day/station/hour order. No UI or station metadata.
    encoded = json.dumps(np.where(np.isfinite(p), p.round(4), -1).tolist(),
                         separators=(",",":")).encode()
    return len(encoded),len(gzip.compress(encoded,compresslevel=5))


def evaluate(data, fitted, delay):
    models, best, iso = fitted
    weekly = {k:defaultdict(lambda:np.zeros(7)) for k in ("brier","entries")}
    segments = defaultdict(lambda:np.zeros(7))
    timing = defaultdict(float)
    stats = np.zeros((6,8))
    observed = 0
    score_parts = []
    sizes = []
    for issue,days in enumerate(issues("test")):
        tick = perf_counter()
        x, base, rule, support, entries, truth = data.batch(days,delay)
        timing["features"] += perf_counter()-tick
        predictions = [base,rule]
        for name,model in models.items():
            tick = perf_counter()
            predictions.append(predict(name,model,x))
            timing[name] += perf_counter()-tick
        tick = perf_counter()
        predictions.append(iso.predict(predictions[NAMES.index(best)]))
        timing["M5"] += perf_counter()-tick
        actual = support & np.isfinite(entries)
        observed += np.isfinite(entries).sum()
        values = [truth[actual]]
        losses, choices = [], []
        for j,raw in enumerate(predictions):
            if len(raw)!=support.sum() or not (np.isfinite(raw)&(raw>=0)&(raw<=1)).all():
                raise ValueError("Unexpected coverage or probability")
            p = np.full(entries.shape,np.nan)
            p[support] = raw
            if issue==0 and delay==14:
                size,gz = payload(p)
                sizes.append(dict(model=NAMES[j],bytes=size,gzip_bytes=gz))
            picked, shift = decisions(entries,p)
            choices.append(picked)
            changed = actual & (shift>0)
            paired = changed & np.isfinite(picked)
            stats[j,:4] += [changed.sum(),paired.sum(),(picked[paired]<entries[paired]).sum(),
                            shift[changed].sum()]
            values.append(p[actual])
            losses.append(np.where(actual,(p-truth)**2,0))
        score_parts.append(np.stack(values))
        shared = actual & np.isfinite(choices).all(axis=0)
        quietest = oracle(entries)
        for j,picked in enumerate(choices):
            stats[j,4:] += [shared.sum(), picked[shared].sum(dtype=float),
                            (picked-quietest)[shared].sum(dtype=float),support.sum()]
        for key,mask,arrays in [("brier",actual,losses),("entries",shared,choices)]:
            daily = np.stack([mask.sum(axis=(1,2))]+[
                v.sum(axis=(1,2),where=mask,dtype=float) for v in arrays],axis=1)
            for week,row in zip((days-pd.Timestamp("2026-02-01")).days//7,daily):
                weekly[key][week] += row
        if delay==14:
            flags = holiday_flags(days)
            for i,d in enumerate(days):
                horizon = ("01–07","08–30","31–60","61–90")[np.searchsorted([7,30,60,90],i+1)]
                groups = [("horizon",horizon), ("holiday","holiday" if flags[i] else "ordinary"),
                          ("day","weekday" if d.weekday()<5 else "weekend")]
                if flags[i]:
                    groups.append(("date",d.date().isoformat()))
                sums = np.array([actual[i].sum()]+[loss[i].sum() for loss in losses])
                for key in groups:
                    segments[key] += sums
            for tier in range(1,5):
                mask = data.stations.station_tier.to_numpy()==tier
                segments["tier",tier] += [actual[:,mask].sum()]+[v[:,mask].sum() for v in losses]
        print(delay,days[0].date(),actual.sum(),flush=True)
    joined = np.concatenate(score_parts,axis=1)
    del score_parts
    rows = []
    for j,name in enumerate(NAMES):
        changed,paired,wins,shift,shared,selected,regret,available = stats[j]
        row = measure(joined[0],joined[j+1])
        rows.append(dict(delay=delay,model=name,**row, observed=int(observed),
                         coverage=row["rows"]/observed, supported=int(available),
                         changed=int(changed),pairs=int(paired),success=wins/paired,
                         avg_shift=shift/changed,shared=int(shared),mean_selected=selected/shared,
                         regret=regret/shared))
        print(name,round(row["brier"],6),round(wins/paired,5),flush=True)
    if delay==14:
        pd.DataFrame([dict(axis=k,value=v,rows=int(a[0]),**dict(zip(NAMES,a[1:]/a[0])))
                      for (k,v),a in segments.items()]).to_csv(OUT/"segments.csv",index=False)
        pd.DataFrame(sizes).to_csv(OUT/"payload.csv",index=False)
    return rows,intervals(weekly,delay),dict(delay=delay,**timing)


def run():
    data = Data(2026)
    fitted = joblib.load(WORK/"models.joblib")
    if fitted[1] != json.loads((OUT/"selection.json").read_text())["selected"]:
        raise ValueError("Selection mismatch")
    rows, bounds, times = [], [], []
    for delay in (14,7,21):
        scores, paired, timing = evaluate(data,fitted,delay)
        rows.extend(scores)
        bounds.extend(paired)
        times.append(timing)
        for file, records in [("scores",rows),("paired",bounds),("timing",times)]:
            pd.DataFrame(records).to_csv(WORK/f"{file}.csv",index=False)
    for file in ["scores","paired","timing"]:
        (WORK/f"{file}.csv").replace(OUT/f"{file}.csv")


if __name__=="__main__":
    run()
