#!/usr/bin/env python3
"""Lossless, restartable archive migration. Old producers must remain stopped."""
import argparse,fcntl,hashlib,json,os,shutil,time,urllib.request,zipfile
from pathlib import Path

def atomic(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_suffix(path.suffix+'.tmp')
    with temp.open('w') as f: json.dump(value,f);f.flush();os.fsync(f.fileno())
    os.replace(temp,path);sync_dir(path.parent)
def sync_dir(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)
def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()
def files_below(root):
    for base,dirs,files in os.walk(root,followlinks=False):
        for n in dirs:
            if (Path(base)/n).is_symlink():raise RuntimeError('Symlink directory')
        for n in files:
            p=Path(base)/n
            if p.is_symlink():raise RuntimeError('Symlink file')
            yield p
def assert_no_producers():
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():continue
        try:cmd=(p/'cmdline').read_bytes().split(b'\0')
        except (FileNotFoundError,PermissionError,ProcessLookupError):continue
        if any(c in (b'BusAccessibilityMapCacheJob',b'BusAccessibilityNormalizedAggregateJob') for c in cmd):
            raise RuntimeError('Old tile producer running: '+p.name)

def run(args):
    root=Path(args.root).resolve();state=Path(args.state).resolve()
    state.mkdir(parents=True,exist_ok=True)
    lock=(state/'migration.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert_no_producers()
    plan_path=state/'plan.json'
    if plan_path.exists():plan=json.loads(plan_path.read_text())
    else:
        plan=[]
        base=root/'accessibility-v4-render-cache'
        for o in sorted(os.scandir(base),key=lambda e:e.name):
            if not o.is_dir(follow_symlinks=False):continue
            grouped={}
            for e in os.scandir(o.path):
                if len(e.name)==15 and e.name[4]=='-' and e.is_dir(follow_symlinks=False):
                    grouped.setdefault(e.name[:10],[]).append(e.name)
            for day,snapshots in sorted(grouped.items()):
                plan.append(dict(base=str(Path(o.path).relative_to(root)),roots=sorted(snapshots),archive=f'accessibility-v4-render-cache/{o.name}/{day}.zip'))
        base=root/'accessibility-aggregates'
        if base.is_dir():
            for o in sorted(os.scandir(base),key=lambda e:e.name):
                if not o.is_dir(follow_symlinks=False):continue
                for kind in ['month','year']:
                    p=Path(o.path)/kind
                    if not p.is_dir():continue
                    for period in sorted(os.scandir(p),key=lambda e:e.name):
                        if period.is_dir(follow_symlinks=False):
                            plan.append(dict(base=str(Path(period.path).relative_to(root)),roots=['.'],archive=f'accessibility-aggregates/{o.name}/{kind}/{period.name}.zip'))
        atomic(plan_path,plan)
    processed=0
    for index,item in enumerate(plan):
        receipt=state/'done'/Path(item['archive']).with_suffix('.json')
        if receipt.exists():continue
        assert_no_producers()
        if shutil.disk_usage(root).free<20*1024**3:raise RuntimeError('20 GiB reserve reached')
        source=(root/item['base']).resolve();archive=root/'.packed'/item['archive']
        if not source.is_relative_to(root) or not archive.resolve().is_relative_to(root/'.packed'):
            raise RuntimeError('Path outside tile root')
        roots=[(source/n).resolve() for n in item['roots']]
        if any(not p.is_relative_to(source) for p in roots):raise RuntimeError('Invalid source')
        atomic(state/'status.json',dict(phase='packing',archive=item['archive'],index=index,total=len(plan),updatedAt=time.time()))
        archive.parent.mkdir(parents=True,exist_ok=True)
        if not archive.exists():
            temp=archive.with_suffix('.zip.tmp');manifest=[]
            with zipfile.ZipFile(temp,'w',compression=zipfile.ZIP_STORED,allowZip64=True) as z:
                for folder in roots:
                    for p in files_below(folder):
                        before=p.stat();name=p.relative_to(source).as_posix();h=hashlib.sha256()
                        with p.open('rb') as src,z.open(name,'w',force_zip64=True) as dest:
                            for b in iter(lambda:src.read(1024*1024),b''):h.update(b);dest.write(b)
                        after=p.stat()
                        if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise RuntimeError('Source changed')
                        manifest.append(dict(name=name,size=after.st_size,sha256=h.hexdigest()))
                z.writestr('.packing-manifest.json',json.dumps(manifest))
            with temp.open('rb') as f:os.fsync(f.fileno())
            verify(temp)
            os.replace(temp,archive);sync_dir(archive.parent)
        manifest=verify(archive)
        # Verify the serving path before removing any source, including after a restart.
        png=[m for m in manifest if m['name'].endswith('.png')]
        for m in [png[i] for i in sorted(set([0,len(png)//2,len(png)-1]))] if png else []:
            url=args.url.rstrip('/')+'/'+item['base']+'/'+m['name']
            with urllib.request.urlopen(url,timeout=60) as response:
                if hashlib.sha256(response.read()).hexdigest()!=m['sha256']:raise RuntimeError('HTTP verification mismatch')
        atomic(state/'status.json',dict(phase='removing-verified-sources',archive=item['archive'],index=index,total=len(plan),updatedAt=time.time()))
        removed=0
        for m in manifest:
            p=(source/m['name']).resolve()
            if not p.is_relative_to(source) or p==source:raise RuntimeError('Unsafe manifest path')
            if p.exists():
                if p.stat().st_size!=m['size'] or digest(p)!=m['sha256']:raise RuntimeError('Original differs; retained: '+str(p))
                removed+=p.stat().st_blocks*512;p.unlink()
        for folder in roots:
            if folder.exists():
                for base,dirs,files in os.walk(folder,topdown=False):
                    if files:raise RuntimeError('Unexpected files retained: '+base)
                    os.rmdir(base)
        atomic(receipt,dict(archive=str(archive),files=len(manifest),archiveBytes=archive.stat().st_size,removedFileAllocated=removed,completedAt=time.time()))
        print(json.dumps(dict(archive=item['archive'],files=len(manifest),archiveBytes=archive.stat().st_size,index=index,total=len(plan))),flush=True)
        processed+=1
        if args.limit and processed>=args.limit:break
        time.sleep(2)
    atomic(state/'status.json',dict(phase='pilot-complete' if args.limit else 'complete',updatedAt=time.time(),total=len(plan)))

def verify(path):
    with zipfile.ZipFile(path) as z:
        manifest=json.loads(z.read('.packing-manifest.json'))
        if not manifest:raise RuntimeError('Empty archive')
        if len(z.namelist())!=len(manifest)+1:raise RuntimeError('Manifest count mismatch')
        for m in manifest:
            if z.getinfo(m['name']).file_size!=m['size']:raise RuntimeError('Archive size mismatch')
            h=hashlib.sha256()
            with z.open(m['name']) as f:
                for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
            if h.hexdigest()!=m['sha256']:raise RuntimeError('Archive hash mismatch')
        return manifest

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--root',default='/home/eljah/apps/buscrawl/dashboard-cache/tiles')
    p.add_argument('--state',default='/home/eljah/data/buscrawl/png-packing')
    p.add_argument('--url',default='http://127.0.0.1:8061/tiles')
    p.add_argument('--limit',type=int,default=0)
    run(p.parse_args())
