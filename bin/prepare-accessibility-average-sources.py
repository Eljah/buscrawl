#!/usr/bin/env python3
"""Prepare only missing archive prerequisites, in an isolated output directory."""
import json
import os
import shutil
import subprocess
import signal
from datetime import datetime, timezone
from pathlib import Path

APP = Path('/home/eljah/apps/buscrawl')
DATA = Path('/home/eljah/data/buscrawl')
ROOT = Path(os.environ.get('BUS_AVERAGE_ROOT', str(DATA / 'accessibility-averages')))
RESERVE = int(os.environ.get('BUS_AVERAGE_RESERVE_BYTES', 20 * 1024**3))


def atomic(path, value):
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')
    temp.replace(path)


def check_space():
    if shutil.disk_usage(ROOT).free < RESERVE + 2 * 1024**3:
        raise RuntimeError('Insufficient disk reserve for source preparation')


def parquet(path):
    # Listing is restricted to one date, never the legacy flat raw directory.
    return path.is_dir() and next(path.rglob('*.parquet'), None) is not None


def run(name, env):
    check_space()
    command = ['java', '-Dspark.driver.host=127.0.0.1', '-Dspark.driver.bindAddress=127.0.0.1',
               '-cp', 'target/classes:target/dependency/*', name]
    process = subprocess.Popen(command, cwd=APP, env={**os.environ, **env}, start_new_session=True)
    while True:
        try:
            code = process.wait(timeout=5)
            if code:
                raise subprocess.CalledProcessError(code, command)
            return
        except subprocess.TimeoutExpired:
            if shutil.disk_usage(ROOT).free < RESERVE:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                raise RuntimeError('Source preparation stopped to preserve disk reserve')


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    sources = {}
    excluded = []
    quality_file = ROOT / 'source-quality.json'
    quality = {d['date']: d for d in json.loads(quality_file.read_text())} if quality_file.exists() else {}
    dates = {p.name for p in (DATA / 'bus-data-parquet-compacted').iterdir()
             if p.is_dir() and p.name.startswith('serviceDate=')}
    dates |= {p.name for p in (DATA / 'traffic-behavior/segment-trips').iterdir()
              if p.is_dir() and p.name.startswith('serviceDate=')}
    if not dates:
        raise RuntimeError('Archive is empty')
    for partition in sorted(dates):
        day = partition.split('=', 1)[1]
        original = DATA / 'traffic-behavior/segment-trips' / partition
        if parquet(original):
            sources[day] = str(original)
            continue
        audit = quality.get(day)
        if audit and (audit.get('knownRouteRows') == 0 or audit.get('identifiedVehicleRows') == 0):
            excluded.append({'date': day, 'reason': 'No recognized routes or no vehicle identities in raw; cannot reconstruct observed rides',
                             'audit': audit})
            print(f'AVERAGE unusable raw date (recorded, not counted as zero): {day}', flush=True)
            continue
        work = ROOT / 'prepared' / day
        target = work / 'traffic/segment-trips' / partition
        if parquet(target) and (work / 'complete.json').exists():
            sources[day] = str(target)
            continue
        check_space()
        work.mkdir(parents=True, exist_ok=True)
        atomic(ROOT / 'status.json', {'status': 'preparing-missing-segment-trips', 'date': day,
                                    'updatedAt': datetime.now(timezone.utc).isoformat()})
        visits = DATA / 'stop-last-pass/stop-visit-events' / partition
        if not parquet(visits):
            raw = DATA / 'bus-data-parquet-compacted' / partition
            if not parquet(raw):
                raise RuntimeError(f'No raw data for missing derived date {day}')
            run('BusStopLastPassAggregationJob', {
                'BUS_PARQUET_DIR': str(raw), 'BUS_STOP_LAST_PASS_DIR': str(work / 'visits'),
                'BUS_STOP_LAST_PASS_STATE_FILE': str(work / 'visits/state.json'),
                'BUS_STOP_LAST_PASS_SPARK_LOCAL_DIR': str(work / 'spark'),
                'BUS_STOP_LAST_PASS_MAX_FILES_PER_RUN': '100000',
                'BUS_STOP_LAST_PASS_VISITS_ONLY': 'true', 'BUS_STOP_LAST_PASS_INPUT_HAS_SOURCE_FILE': 'false',
                'BUS_STOP_LAST_PASS_OUTPUT_PARTITIONS': '2', 'BUS_STOP_LAST_PASS_BOOTSTRAP_MODE': 'full-history'})
            visits = work / 'visits/stop-visit-events' / partition
        if not parquet(visits):
            raise RuntimeError(f'Raw exists but no stop visits for {day}; manual quality investigation required')
        # A symlink preserves serviceDate partition discovery in the existing job.
        input_root = work / 'visit-input'
        input_root.mkdir(exist_ok=True)
        link = input_root / partition
        if not link.exists():
            link.symlink_to(visits, target_is_directory=True)
        run('BusTrafficBehaviorAggregationJob', {
            'BUS_STOP_VISITS_DIR': str(input_root), 'BUS_TRAFFIC_BEHAVIOR_DIR': str(work / 'traffic'),
            'BUS_TRAFFIC_BEHAVIOR_STATE_FILE': str(work / 'traffic/state.json'),
            'BUS_TRAFFIC_BEHAVIOR_SPARK_LOCAL_DIR': str(work / 'spark'),
            'BUS_TRAFFIC_BEHAVIOR_MAX_FILES_PER_RUN': '100000',
            'BUS_TRAFFIC_BEHAVIOR_OUTPUT_PARTITIONS': '2', 'BUS_TRAFFIC_BEHAVIOR_EVENTS_ONLY': 'true'})
        if not parquet(target):
            raise RuntimeError(f'No segment trips produced for {day}; refusing to silently exclude the date')
        atomic(work / 'complete.json', {'date': day, 'source': str(visits)})
        sources[day] = str(target)
    atomic(ROOT / 'sources.json', sources)
    atomic(ROOT / 'coverage.json', {'includedDates': sorted(sources), 'excludedDates': excluded})
    print(f'AVERAGE sources ready: {len(sources)} dates; {min(sources)} .. {max(sources)}', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        atomic(ROOT / 'status.json', {'status': 'source-preparation-failed', 'error': str(error),
                                    'updatedAt': datetime.now(timezone.utc).isoformat()})
        raise
