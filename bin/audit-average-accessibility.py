#!/usr/bin/env python3
"""Bounded archive inventory: no recursive listing of raw/spool directories."""
import gzip
import json
import os
import struct
import urllib.request
from pathlib import Path

app = Path('/home/eljah/apps/buscrawl')
data = Path('/home/eljah/data/buscrawl')
result = {}
for name in ['traffic-behavior/segment-trips', 'bus-data-parquet-compacted']:
    root = data / name
    result[name] = sorted(p.name for p in root.iterdir() if p.is_dir() and p.name.startswith('serviceDate='))
with urllib.request.urlopen('http://127.0.0.1:8061/api/accessibility-origins-config', timeout=120) as response:
    origins = json.load(response)['origins']
result['origins'] = len(origins)
result['uniqueStopIds'] = len({str(s) for o in origins for s in o['stopIds']})
with gzip.open(app / 'dashboard-cache/accessibility-walk-cache-primitive.bin.gz', 'rb') as f:
    header = struct.unpack('>i iddd i'.replace(' ', ''), f.read(36))
    for _ in range(header[-1]):
        n = struct.unpack('>H', f.read(2))[0]
        f.read(n)
    result['walkCache'] = dict(zip(['segments', 'candidates'], struct.unpack('>ii', f.read(8))))
samples = []
root = app / 'dashboard-cache/tiles/accessibility-v4-render-cache/tasma'
dirs = sorted(p for p in root.iterdir() if p.is_dir())
for p in dirs[::max(1, len(dirs)//8)][:8]:
    mode = p / 'total-normalized'
    sizes = [f.stat().st_size for f in mode.glob('*/*/*.png')]
    samples.append({'snapshot': p.name, 'files': len(sizes), 'bytes': sum(sizes)})
result['tileSamples'] = samples
print(json.dumps(result, ensure_ascii=False, indent=2))
