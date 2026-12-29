"""Read-only production checks. Each section runs even if another fails."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from scripts.check_freshness import source_status
from scripts.dashboard_release import CONFIG, verify_live
from scripts.network_forecast import NY, digest, verify
from scripts.publish_demand import api, gh, REPO
from scripts.update_planner import check_feed

DAY = timedelta(days=1)


def due(now):
    # Give Monday and Thursday jobs until midnight UTC to finish.
    day = now.date() - DAY
    while day.weekday() not in (0, 3):
        day -= DAY
    return day


def refresh_status(runs, deadline):
    completed = [r for r in runs if r['status'] == 'completed']
    if not completed:
        raise ValueError('No completed refresh')
    last = completed[0]
    detail = f"[{last['event']} {last['created_at']}]({last['html_url']})"
    if last['conclusion'] != 'success' or last['created_at'][:10] < str(deadline):
        raise ValueError(f"{detail} · {last['conclusion']} · expected success since {deadline}")
    return detail


def refresh(name, now):
    path = f'actions/workflows/{name}.yml'
    if api(path)['state'] != 'active':
        raise ValueError('Workflow disabled')
    runs = api(path + '/runs?branch=main&per_page=30')['workflow_runs']
    return refresh_status(runs, due(now))


def feed(now):
    _, updated, observed = source_status()
    check_feed(now, observed, {})
    return f"Observed through {observed.isoformat()} · updated {updated.date()} · {(now-observed).days} days behind"


def coverage(info, now):
    issued = datetime.fromisoformat(info['issued'])
    day = issued.astimezone(NY).date()
    if issued > now or day < due(now):
        raise ValueError(f"Unexpected issue date {day}")
    check_feed(now, datetime.fromisoformat(info['through']), {})
    ratio = info['supported'] / info['eligible']
    if not .99 <= ratio <= 1:
        raise ValueError(f"Unexpected forecast coverage {ratio:.2%}")
    return f"{day} · cutoff {info['cutoff']} · {info['supported']:,} supported ({ratio:.2%})"


def download(asset, target):
    target.write_bytes(gh('api', '-H', 'Accept: application/octet-stream',
                          f'repos/{REPO}/releases/assets/{asset}'))


def publication(now):
    pointer = json.loads(CONFIG.read_text())
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        bundle = root/'dashboard.zip'
        download(pointer['asset_id'], bundle)
        if digest(bundle) != pointer['sha256']:
            raise ValueError('Dashboard bundle checksum mismatch')
        with ZipFile(bundle) as z:
            z.extractall(root/'site')
        site = root/'site'
        html = (site/'index.html').read_text()
        meta = json.loads(html.split('const issue=', 1)[1].split(';</script>', 1)[0])
        day = datetime.fromisoformat(meta['issued']).astimezone(NY).date()
        tag = f'issue-{day}'
        release = api('releases/tags/' + tag)
        asset, = [a for a in release['assets'] if a['name'] == tag+'.zip']
        archive = root/'archive.zip'
        download(asset['id'], archive)
        folder = root/tag
        with ZipFile(archive) as z:
            z.extractall(folder)
        info = verify(folder)
        calibration = Path('results/intervals/calibration.json')
        if (info['calibration_sha256'] != digest(calibration) or
                info['model_sha256'] != json.loads(calibration.read_text())['model_sha256']):
            raise ValueError('Unexpected model or calibration')
        if (any(info[k] != meta[k] for k in ('issued', 'cutoff', 'timezone')) or
                [s['id'] for s in info['stations']] != [s['id'] for s in meta['stations']] or
                meta['days'] != {d: {'sha256': v['sha256']} for d,v in info['days'].items()}):
            raise ValueError('Dashboard differs from scoring archive')
        result = coverage(info, now)
        verify_live(site)
        return result + ' · archive and live files verified'


def main():
    now = datetime.now(timezone.utc)
    lines = [f'## Production check · {now:%Y-%m-%d %H:%M UTC}', '']
    failed = False
    for label, check in [('Demand', lambda: refresh('refresh_demand', now)),
                         ('Planner', lambda: refresh('update_forecast', now)),
                         ('MTA', lambda: feed(now)),
                         ('Publication', lambda: publication(now))]:
        try:
            lines.append(f'- **{label}** · {check()}')
        except Exception as error:
            failed = True
            lines.append(f'- **{label} FAILED** · {type(error).__name__} {error}')
    report = '\n'.join(lines)
    print(report)
    if 'GITHUB_STEP_SUMMARY' in os.environ:
        Path(os.environ['GITHUB_STEP_SUMMARY']).write_text(report)
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
