import subprocess, re
from datetime import datetime, timedelta
from pathlib import Path
from zipfile import ZipFile


from scripts import network_forecast as net, stage_dashboard as stage
from scripts.dashboard_release import package

REPO = 'zhou-ray/mta-congestion'

def gh(*args):
    return subprocess.check_output(['gh', 'release', *args, '-R', REPO], text=True)

def assets():
    template = Path('data/cache/dashboard-20261227.zip')
    if net.digest(template) != 'b66f6ed011f067b128fd426e1a9a6263d16f2ff494bf25b506e267c3c215770e':
        raise ValueError('Unverified map template')
    with ZipFile(template) as z:
        files = {p[17:]: z.read(p) for p in z.namelist() if re.fullmatch('[a-f0-9]{16}-[^/]+', p)}
    files.update({name: (stage.SOURCE/name).read_bytes() for name in stage.APP})
    return files

def main():
    gh('download','model-r6','-p','R6.ubj','-D',str(net.MODELS))
    gh('download','model-r6','-p','dashboard-20261227.zip','-D','data/cache')
    tags = set(gh('list','--limit','100','--json','tagName','--jq','.[].tagName').splitlines())
    cutoff = (datetime.now(net.NY).date()-timedelta(days=112)).isoformat()
    for tag in sorted(tags):
        if re.fullmatch('issue-\\d{4}-\\d{2}-\\d{2}',tag) and tag[6:] >= cutoff:
            gh('download',tag,'-p',tag+'.zip')
            with ZipFile(tag+'.zip') as z:
                z.extractall(net.ARCHIVE/tag[6:])
    net.run()
    folder, manifest, _ = stage.verified_issue()
    tag = 'issue-'+folder.name
    if tag not in tags:
        with ZipFile(tag+'.zip','x') as z:
            for name in ["manifest.json", "forecast.npz", *(d+".json" for d in manifest["days"])]:
                file = folder/name
                z.write(file,file.name)
        gh('create',tag,tag+'.zip','--latest=false','--notes','Hourly entry forecasts, daily grids and scoring arrays')
    scores = list((net.ARCHIVE/'scores').glob('*.json'))
    if scores:
        with ZipFile('scores.zip','w') as z:
            for file in scores:
                z.write(file,file.name)
        gh('upload',tag,'scores.zip','--clobber')
    package(stage.stage(static_assets=assets()), Path('dashboard-'+folder.name.replace('-','')+'.zip'))

if __name__ == '__main__':
    main()
