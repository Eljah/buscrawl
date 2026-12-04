#!/usr/bin/env python3
import importlib.util,tempfile,threading,zipfile
from pathlib import Path
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer

spec=importlib.util.spec_from_file_location('packing',Path(__file__).with_name('pack-accessibility-tiles.py'))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
with tempfile.TemporaryDirectory(prefix='packing-test-',dir='/home/eljah/data/buscrawl') as tmp:
    root=Path(tmp)/'tiles';state=Path(tmp)/'state'
    folder=root/'accessibility-v4-render-cache/test/2026-06-21-0800/total/11/1'
    folder.mkdir(parents=True)
    for i in range(3):(folder/f'{i}.png').write_bytes(bytes([i])*100)
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path=self.path.removeprefix('/tiles/');parts=path.split('/')
            archive=root/'.packed'/parts[0]/parts[1]/(parts[2][:10]+'.zip')
            with zipfile.ZipFile(archive) as z:b=z.read('/'.join(parts[2:]))
            self.send_response(200);self.end_headers();self.wfile.write(b)
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    args=SimpleNamespace(root=str(root),state=str(state),url=f'http://127.0.0.1:{server.server_port}/tiles',limit=1)
    old=m.digest;calls=[0]
    def interrupted(p):
        calls[0]+=1
        if calls[0]==2:raise RuntimeError('simulated restart during deletion')
        return old(p)
    m.digest=interrupted
    try:
        try:m.run(args)
        except RuntimeError as e:
            if str(e)!='simulated restart during deletion':raise
        else:raise AssertionError('Expected interrupted migration')
        assert len(list(folder.glob('*.png')))==2
        m.digest=old;m.run(args)
        assert not folder.exists()
        assert len(list((state/'done').rglob('*.json')))==1
        m.run(args)
        print('Migration: HTTP ZIP verification, interrupted deletion recovery and idempotent rerun passed')
    finally:server.shutdown();server.server_close()
