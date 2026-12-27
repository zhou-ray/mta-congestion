"""Evaluate the locked 2025 choices on matched 2026 issuance-target pairs."""
from collections import defaultdict

import holidays
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score

from scripts.adaptive import OUT, Replay, prepare
from scripts.backtest_planner import recommend


def finalists():
    data = pd.read_csv(OUT / "selection.csv")
    return list(data.loc[data.selected, ["family", "weeks", "half", "prior"]].itertuples(index=False, name=None))


def rank_metrics(samples):
    # Each weekly slot repeats across forecast days. Keep positive/negative counts.
    p, n, h = np.concatenate(samples, axis=1)
    weights = np.r_[h, n-h]
    y = np.repeat([1, 0], len(p))
    pred = np.tile(p, 2)
    clipped = np.clip(p, np.finfo(float).eps, 1-np.finfo(float).eps)
    return dict(roc_auc=roc_auc_score(y, pred, sample_weight=weights),
                average_precision=average_precision_score(y, pred, sample_weight=weights),
                log_loss=-(h@np.log(clipped)+(n-h)@np.log1p(-clipped))/n.sum(),
                ece=abs(np.bincount(np.minimum((10*p).astype(int),9), weights=n*p-h)).sum()/n.sum(),
                prevalence=h.sum()/n.sum(), mean_score=n@p/n.sum())


def decisions(entries, predictions):
    hours = np.arange(24)
    chosen = recommend(predictions.reshape(-1,24)).reshape(entries.shape)
    return np.take_along_axis(entries, chosen, axis=2), abs(chosen-hours)


def oracle(entries):
    padded = np.pad(entries, ((0,0),(0,0),(2,2)), constant_values=np.inf)
    return np.fmin.reduce([padded[:,:,i:i+entries.shape[-1]] for i in range(5)])


def groups(days, replay):
    weekday = (days.weekday < 5)[:, None, None]
    peak = weekday & np.isin(np.arange(24), [7,8,9,16,17,18])
    holiday = holidays.US(subdiv="NY", years=2026)
    return dict(month=days.month.to_numpy()[:,None,None],
                horizon=np.searchsorted([7,30,60,90],np.arange(1,len(days)+1))[:,None,None],
                weekday=weekday, weekday_peak=peak,
                holiday=np.array([d.date() in holiday for d in days])[:,None,None],
                volume=replay.tier[None,:,None], change=replay.changed[None,:,None])


def intervals(weekly, delay):
    rows = []
    for metric, groups in weekly.items():
        x = np.stack(list(groups.values()))
        rng = np.random.default_rng(42)
        sums = rng.multinomial(len(x), np.full(len(x), 1/len(x)), size=5000) @ x
        for j in range(1, x.shape[1]):
            delta = (sums[:,j]-sums[:,1])/sums[:,0]
            lo, hi = np.quantile(delta,[.025,.975])
            rows.append(dict(delay=delay, metric=metric, model=f"M{j-1}",
                             delta=(x[:,j]-x[:,1]).sum()/x[:,0].sum(), low=lo, high=hi))
    return rows


def evaluate(replay, configs, delay):
    totals = np.zeros((len(configs), 10))
    slices = defaultdict(lambda: np.zeros(len(configs)+1))
    weekly = {k: defaultdict(lambda: np.zeros(len(configs)+1)) for k in ["brier", "entries"]}
    samples = [[] for _ in configs]
    reductions = [[] for _ in configs]
    observed = matched = 0
    for days, entries, truth, skip, tables in replay.issues(configs, delay):
        common = np.isfinite(truth) & np.isfinite(np.stack(tables)).all(axis=0)[days.weekday]
        observed += np.isfinite(truth).sum()
        matched += common.sum()
        best = oracle(entries)
        outcomes, losses = [], []
        for j, table in enumerate(tables):
            p = table[days.weekday]
            np.copyto(p, np.nan, where=skip[:, None, :])
            picked, shift = decisions(entries, p)
            outcomes.append(picked)
            changed = common & (shift > 0)
            valid = changed & np.isfinite(picked)
            reduction = entries[valid]-picked[valid]
            reductions[j].append(np.stack([reduction, 100*reduction/entries[valid]]))
            loss = np.where(common, (truth-p)**2, 0.)
            losses.append(loss)
            totals[j,:7] += [(np.isfinite(p)&np.isfinite(truth)).sum(),loss.sum(),changed.sum(),
                             valid.sum(),(reduction>0).sum(),shift[changed].sum(),(reduction==0).sum()]
            for weekday in range(7):
                mask = days.weekday == weekday
                n = common[mask].sum(axis=0)
                h = np.where(common[mask],truth[mask],0).sum(axis=0)
                keep = n > 0
                samples[j].append(np.stack([table[weekday][keep], n[keep], h[keep]]))

        shared = common & np.isfinite(outcomes).all(axis=0)
        for j, picked in enumerate(outcomes):
            totals[j,7:] += shared.sum(),picked[shared].sum(dtype=float),(picked-best)[shared].sum(dtype=float)
        for metric, mask, values in [("entries", shared, outcomes), ("brier", common, losses)]:
            daily = np.stack([mask.sum(axis=(1,2))]+[
                np.sum(v, axis=(1,2), where=mask, dtype=float) for v in values], axis=1)
            for week, row in zip((days-pd.Timestamp("2026-02-01")).days//7, daily):
                weekly[metric][week] += row
        if delay == 14:
            for axis, labels in groups(days,replay).items():
                for label in np.unique(labels):
                    mask = common & (labels==label)
                    slices[axis, label] += [mask.sum()]+[np.sum(v, where=mask) for v in losses]
        print(delay, days[0].date(), matched, flush=True)

    rows = []
    for j, (name, *_) in enumerate(configs):
        covered, loss, changed, paired, wins, hours, ties, shared, selected, regret = totals[j]
        median, pct = np.median(np.concatenate(reductions[j],axis=1),axis=1)
        rows.append(dict(delay=delay, model=name, observed=observed, matched=matched,
                         coverage=covered/observed, brier=loss/matched, **rank_metrics(samples[j]),
                         changed=int(changed), change_rate=changed/matched, pairs=int(paired),
                         success=wins/paired, ties=int(ties), median_reduction=median,
                         median_percent=pct, mean_shift=hours/changed, common_choices=int(shared),
                         mean_selected=selected/shared, regret=regret/shared))
    segments = [dict(axis=k, value=label, rows=int(v[0]),
                     **{c[0]:v[i+1]/v[0] for i,c in enumerate(configs)})
                for (k,label),v in slices.items()]
    return rows, intervals(weekly, delay), segments


def report():
    replay = Replay(2026)
    configs = finalists()
    rows, paired = [], []
    for delay in (14,7,21):
        results, bounds, segments = evaluate(replay, configs, delay)
        rows.extend(results)
        paired.extend(bounds)
        if segments:
            pd.DataFrame(segments).to_csv(OUT/"segments.csv",index=False)
        print(pd.DataFrame(results)[["model","coverage","brier","success","regret"]])
    pd.DataFrame(rows).to_csv(OUT/"scores.csv", index=False)
    pd.DataFrame(paired).to_csv(OUT/"intervals.csv", index=False)


if __name__ == "__main__":
    prepare(2026)
    report()
