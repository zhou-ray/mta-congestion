"""Build the static performance view from the published report, without dependencies."""
from datetime import date
import json
from pathlib import Path
import re

SOURCE = Path('results/network/performance.md')
TEMPLATE = Path(__file__).with_suffix('.html')


def render(report):
    match = re.search(r'MTA observations through \*\*([\d-]+)\*\* · (\d+) issues with matches', report)
    if not match:
        raise ValueError('Missing performance report header')
    cutoff, count = match.groups()
    groups = {}
    for section in report.split('\n## ')[1:]:
        name, *lines = section.splitlines()
        rows = []
        for line in lines:
            if ' | ' in line and not line.startswith('Group |'):
                cells = line.split(' | ')
                if len(cells) != 9 or not cells[1].replace(',', '').isdigit():
                    raise ValueError('Malformed comparison row')
                rows.append(cells)
        if rows:
            groups[name] = rows
    if (int(count) and 'Latest forecast' not in groups) or (not int(count) and groups):
        raise ValueError('Inconsistent report')
    payload = dict(cutoff=date.fromisoformat(cutoff).isoformat(), count=int(count), groups=groups)
    return TEMPLATE.read_text().replace('__REPORT__',json.dumps(payload).replace('<',r'\u003c')).encode()


def page():
    return render(SOURCE.read_text())
