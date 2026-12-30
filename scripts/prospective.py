"""Aggregate matched predictions without retaining station-hour records."""
from collections import defaultdict
from datetime import timedelta

import numpy as np


class Report:
    def __init__(self):
        self.groups = defaultdict(lambda: np.zeros(6))
        self.seen = set()
        self.issues = []

    def add(self, issue, dates, mask, y, p, typical, hit, width, boroughs):
        # Issues arrive newest first. Reserve entire days even if support differs.
        if self.issues and issue >= self.issues[-1]:
            raise ValueError("Expected distinct issues in descending order")
        self.issues.append(issue)
        day, station, _ = np.nonzero(mask)
        fresh = np.array([d not in self.seen for d in dates])[day]
        self.seen.update(dates)
        error = abs(y-p)
        reference = abs(y-typical)

        def collect(section, label, select):
            if select.any():
                self.groups[section, label] += [
                    select.sum(), y[select].sum(), error[select].sum(),
                    reference[select].sum(), hit[select].sum(), width[select].sum()]

        for low, high in [(1, 7), (8, 14), (15, 30), (31, 60), (61, 90)]:
            collect("Lead days", f"{low:02d}–{high:02d}", (day >= low-1) & (day < high))
        if not fresh.any():
            return
        collect("Latest forecast", "Network", fresh)
        for area in np.unique(boroughs):
            collect("Borough", area, fresh & (boroughs == area)[station])
        for label, select in [('Under 100', typical < 100),
                              ('100–499', (typical >= 100) & (typical < 500)),
                              ('500+', typical >= 500)]:
            collect("Typical entries per hour", label, fresh & select)
        weeks = np.array([str((d-timedelta(days=d.weekday())).date()) for d in dates])
        for week in np.unique(weeks):
            collect("Target week starting Monday", week, fresh & (weeks[day] == week))

    def markdown(self, cutoff):
        lines = ["# Prospective station entry performance", "",
                 f"MTA observations through **{cutoff}** · {len(self.issues)} issues with matches", ""]
        if not self.groups:
            lines.append("Waiting for matching MTA observations. No accuracy estimate is available yet.")
        for section in ["Latest forecast", "Borough", "Typical entries per hour",
                        "Target week starting Monday", "Lead days"]:
            rows = [(k, v) for (s, k), v in self.groups.items() if s == section]
            if not rows:
                continue
            lines += [f"## {section}", ""]
            if section == "Lead days":
                lines += ["All issued forecasts. A station-hour can occur at multiple leads. "
                          "Day 1 is the day after issuance. Longer leads mature later.", ""]
            lines += ["Group | Matches | R6 MAE | Mean MAE | MAE reduction | R6 WAPE | Mean WAPE | 90% coverage | Width",
                      "---|---:|---:|---:|---:|---:|---:|---:|---:"]
            for label, (n, actual, error, base, hits, width) in sorted(rows):
                gain = f"{1-error/base:+.1%}" if base else "—"
                wape = f"{error/actual:.1%}" if actual else "—"
                reference = f"{base/actual:.1%}" if actual else "—"
                lines.append(f"{label} | {n:,.0f} | {error/n:.2f} | {base/n:.2f} | {gain} | "
                             f"{wape} | {reference} | {hits/n:.1%} | {width/n:.1f}")
            lines.append("")
        weeks = sorted((k,v) for (s,k),v in self.groups.items() if s.startswith("Target week"))
        if len(weeks) > 1:
            peak = max(max(v[2],v[3])/v[0] for _,v in weeks)
            lines += ["## Weekly MAE in entries", "", "Shorter bars indicate lower error.", "", "```"]
            for week, v in weeks:
                for name, total in [("R6", v[2]), ("Mean", v[3])]:
                    mae = total/v[0]
                    bar = "█" * round(24*mae/peak) if peak else ""
                    lines.append(f"{week}  {name:4} {mae:7.2f}  {bar}")
            lines.append("```")
        lines += ["", "Latest forecast, borough, demand and weekly tables use one issue per target day, "
                  "the newest issued before that day. Missing observations and unsupported predictions "
                  "are excluded from both models. Weekly totals can include partial weeks.", "",
                  "R6 is compared with the archived 52-week same-weekday, same-hour mean. "
                  "Positive MAE reduction favors R6. WAPE divides total absolute error by total entries. "
                  "Coverage measures observations inside the nominal 90% prediction interval. "
                  "Width and MAE are in entries. A dash means a zero denominator.", "",
                  "The refresh uses recent forecast archives (up to 112 days old). "
                  "Figures may change with MTA revisions and the rolling window."]
        return "\n".join(lines)+"\n"
