"""Run from a clean project checkout after refresh.py."""
import base64, hashlib, json, re, subprocess, sys, time
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from urllib.error import URLError
from zipfile import ZipFile


from scripts.dashboard_release import check, BASE

REPO = 'zhou-ray/mta-congestion'
POINTER = 'contents/results/network/pages.json'

def gh(*args):
    return subprocess.check_output(['gh',*args])

def api(path,*args):
    return json.loads(gh('api','repos/'+REPO+'/'+path,*args))

def releases():
    return {r['tag_name'][16:]:r for r in api('releases?per_page=100')
            if re.fullmatch(r'dashboard-input-[0-9]{8}',r['tag_name'])
            and not r['draft'] and len(r['assets']) == 1
            and r['assets'][0]['name'] == 'dashboard-'+r['tag_name'][16:]+'.zip'}

def validated(bundle):
    with TemporaryDirectory() as tmp:
        with ZipFile(bundle) as z:
            z.extractall(tmp)
            files = check(Path(tmp))
            if sorted(z.namelist()) != sorted(map(str,files)):
                raise ValueError('Unexpected ZIP members')
            return files

def sha(blob):
    return hashlib.sha256(blob).hexdigest()

def publish_report():
    path = 'contents/results/network/performance.md'
    content = Path('data/prospective/volume-v1/performance.md').read_bytes()
    prior = api(path)
    if base64.b64decode(prior['content']) != content:
        api(path, '-X', 'PUT', '-f', 'sha='+prior['sha'],
            '-f', 'content='+base64.b64encode(content).decode(),
            '-f', 'message=Update prospective forecast performance')


def main():
    bundle, = Path('.').glob('dashboard-????????.zip')
    day = bundle.stem[10:]
    files = validated(bundle)
    prior = api(POINTER)
    current = json.loads(base64.b64decode(prior['content']))
    known = releases()
    if not known or day < max(known) or current['asset_id'] not in [r['assets'][0]['id'] for r in known.values()]:
        raise ValueError('Unexpected dashboard version')
    if day not in known:
        gh('release','create','dashboard-input-'+day,str(bundle),'-R',REPO,
           '--target','main','--latest=false','--notes','Rounded 90-day station demand estimates')
    asset = releases()[day]['assets'][0]
    remote = Path('remote.zip')
    remote.write_bytes(gh('api','-H','Accept: application/octet-stream',
                          f"repos/{REPO}/releases/assets/{asset['id']}"))
    if validated(remote) != files:
        raise ValueError('Remote dashboard differs')
    pointer = dict(asset_id=asset['id'],sha256=sha(remote.read_bytes()))
    publish_report()
    if current != pointer:
        content = base64.b64encode((json.dumps(pointer,indent=2)+'\n').encode()).decode()
        api(POINTER,'-X','PUT','-f','sha='+prior['sha'],'-f','content='+content,
            '-f','message=Refresh demand dashboard '+day)

def cleanup():
    pointer = json.loads(base64.b64decode(api(POINTER)["content"]))
    known = releases()
    day = max(known)
    if known[day]["assets"][0]["id"] != pointer["asset_id"]:
        raise RuntimeError("Latest release is not active")
    bundle = Path("active.zip")
    bundle.write_bytes(gh("api","-H","Accept: application/octet-stream",f"repos/{REPO}/releases/assets/{pointer['asset_id']}"))
    if sha(bundle.read_bytes()) != pointer["sha256"]:
        raise ValueError("Unexpected active bundle")
    files = validated(bundle)
    days = sorted(p for p in files if p.suffix == '.json')
    def live(path):
        with urlopen(BASE+'dashboard/'+str(path)+'?v='+str(time.time_ns()),timeout=10) as r:
            return sha(r.read()) == files[path]
    for _ in range(40):
        try:
            if all(live(p) for p in [Path('index.html'),days[0],days[-1]]):
                break
        except (URLError,TimeoutError):
            pass
        time.sleep(15)
    else:
        raise RuntimeError('Pages verification timed out. Retaining releases.')
    known = releases()
    if max(known) != day or json.loads(base64.b64decode(api(POINTER)['content'])) != pointer:
        raise RuntimeError('Pointer changed. Retaining releases.')
    for old in sorted(known,reverse=True)[3:]:
        gh('release','delete',known[old]['tag_name'],'--yes','-R',REPO)

if __name__ == '__main__':
    cleanup() if sys.argv[1:] == ["cleanup"] else main()
