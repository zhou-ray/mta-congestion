"""Post-selection checks for common support and smoothed tie breaking."""
import numpy as np
import pandas as pd

from scripts.adaptive import OUT, Replay
from scripts.adaptive_report import decisions, finalists


def check():
    totals = np.zeros(8)
    for days, entries, truth, skip, tables in Replay(2026).issues(finalists()):
        fixed, rolling, smooth = (tables[i][days.weekday] for i in [0,2,5])
        for p in (fixed, rolling, smooth):
            np.copyto(p,np.nan,where=skip[:,None,:])
        both = np.isfinite(fixed) & np.isfinite(rolling) & np.isfinite(entries)
        common = np.isfinite(np.stack(tables)).all(axis=0)[days.weekday] & np.isfinite(entries)
        _, old = decisions(entries,rolling)
        picked, new = decisions(entries,smooth)
        extra = common & (old == 0) & (new > 0) & np.isfinite(picked)
        totals += [both.sum(), ((truth-fixed)[both]**2).sum(), ((truth-rolling)[both]**2).sum(),
                   extra.sum(), (extra & (rolling==0)).sum(), (extra & (picked<entries)).sum(),
                   (extra & (rolling==0) & (picked<entries)).sum(), (common & (old>0) & (new==0)).sum()]
    n, fixed, rolling, extra, zero, wins, zero_wins, lost = totals
    pd.DataFrame([dict(matched=int(n), fixed_brier=fixed/n, rolling_brier=rolling/n,
                       additional_pairs=int(extra), zero_rate_origins=int(zero),
                       success=wins/extra, zero_success=zero_wins/zero,
                       dropped_changes=int(lost))]).to_csv(OUT/"support.csv",index=False)


if __name__ == "__main__":
    check()
