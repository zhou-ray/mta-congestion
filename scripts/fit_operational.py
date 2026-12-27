"""Train in 2024, select in early 2025 and calibrate on later 2025 issues."""
import json
from time import perf_counter

import joblib
import numpy as np
import pandas as pd
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from scripts.operational import Data, OUT, WORK, issues


def predict(name, model, x):
    kwargs = {"base_margin": x.baseline_logit.to_numpy()} if name=="M4" else {}
    return model.predict_proba(x, **kwargs)[:,1].astype(float)


def fit():
    data = Data(2025)
    WORK.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)
    parts, labels = [], []
    for days in issues("fit"):
        x, _, _, mask, _, truth = data.batch(days,14,rng)
        parts.append(x)
        labels.append(truth[mask])
    train = pd.concat(parts, ignore_index=True)
    y = np.concatenate(labels)
    del parts, labels
    print("Training",train.shape,flush=True)
    params = dict(n_estimators=180, max_depth=5, learning_rate=.07, random_state=42,
                  tree_method="hist", n_jobs=4)
    models = {"M2": make_pipeline(StandardScaler(), LogisticRegression(max_iter=300,tol=1e-6)),
              "M3": XGBClassifier(**params), "M4": XGBClassifier(**params)}
    seconds = {}
    for name, model in models.items():
        t = perf_counter()
        kwargs = {"base_margin": train.baseline_logit.to_numpy()} if name=="M4" else {}
        model.fit(train,y,**kwargs)
        seconds[name] = perf_counter()-t
        print(name,seconds[name],flush=True)
    del train
    loss = {name: 0. for name in ["M0","M1",*models]}
    n = 0
    for days in issues("select"):
        x, base, rule, mask, entries, truth = data.batch(days,14)
        valid = np.isfinite(entries[mask])
        scores = dict(M0=base,M1=rule)
        scores.update({name:predict(name,m,x) for name,m in models.items()})
        for name,p in scores.items():
            loss[name] += ((p[valid]-truth[mask][valid])**2).sum()
        n += int(valid.sum())
    best = min(models,key=loss.get)
    print("Selected",best,flush=True)
    scores, labels = [], []
    for days in issues("calibrate"):
        x, _, _, mask, entries, truth = data.batch(days,14)
        valid = np.isfinite(entries[mask])
        scores.append(predict(best,models[best],x)[valid])
        labels.append(truth[mask][valid])
    t = perf_counter()
    iso = IsotonicRegression(out_of_bounds="clip").fit(np.concatenate(scores), np.concatenate(labels))
    seconds["M5"] = perf_counter()-t
    record = dict(train=len(y), features=list(x.columns), selection_rows=n,
                  selection_brier={k:v/n for k,v in loss.items()}, selected=best,
                  calibration_rows=sum(map(len,labels)), fit_seconds=seconds)
    (OUT/"selection.json").write_text(json.dumps(record,indent=2)+"\n")
    joblib.dump((models,best,iso),WORK/"models.joblib")


if __name__=="__main__":
    fit()
