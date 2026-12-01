"""Concurrent private-file ingestion, analysis and HTTP in a fresh local cluster.

This is a finite replay benchmark. It never loads an existing configuration or
connects to production. Four short windows do not certify a 28-day workload,
labelled accuracy, real ES transport or an eight-hour operational pilot.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import queue
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SCOPE = 'p24:offline:concurrent'
INSTANCE = 'offline-concurrent-test'
FIVE = 300_000_000_000


def plan(manifest):
    from compact_behavior.extract import instant
    manifest = Path(manifest).resolve(strict=True)
    rows = json.loads(manifest.read_text(encoding='utf-8-sig')).get('windows')
    if not isinstance(rows, list) or not 1 <= len(rows) <= 288:
        raise ValueError('BOUNDED_WINDOW_MANIFEST_REQUIRED')
    result = []
    for row in rows:
        name = row.get('file') if isinstance(row, dict) else None
        if (not isinstance(name, str) or not name or Path(name).name != name
                or '\\' in name or name in ('.', '..')):
            raise ValueError('CAPTURE_BASENAME_REQUIRED')
        path = (manifest.parent / name).resolve(strict=True)
        if path.parent != manifest.parent or not path.is_file():
            raise ValueError('CAPTURE_MUST_BE_INSIDE_MANIFEST_DIRECTORY')
        start, end = instant(row.get('window_start')), instant(row.get('window_end'))
        if (row.get('complete') is not True or type(row.get('count')) is not int
                or row['count'] < 0 or start % FIVE or end - start != FIVE
                or result and start != result[-1]['end']):
            raise ValueError('CONTIGUOUS_COMPLETE_WINDOWS_REQUIRED')
        result.append(dict(file=str(path), start=start, end=end, count=row['count'],
                           sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    return result


def percentile(values, proportion=.95):
    if not values:
        return None
    ordered = sorted(values)
    point = (len(ordered) - 1) * proportion
    low, high = math.floor(point), math.ceil(point)
    return ordered[low] + (ordered[high] - ordered[low]) * (point - low)


def connect(config, *, bootstrap=False, readonly=False):
    from userid_product.storage import Database
    return Database(config, expected_database=config['dbname'], instance_id=INSTANCE,
                    bootstrap=bootstrap, read_only=readonly)


def producer(config, windows, events, stop, finished, deadline):
    from userid_product.source import WindowFile
    from userid_product.extraction import extract_window
    from userid_product.storage import Repository
    db = None
    try:
        db = connect(config); repo = Repository(db)
        events.put(dict(stage='INGEST_CONNECTED', backend_pid=db.conn.info.backend_pid))
        for window in windows:
            if stop.is_set() or time.monotonic() > deadline:
                raise TimeoutError('FINITE_REPLAY_DEADLINE')
            began = time.monotonic()
            certificate, extracted = extract_window(WindowFile(window['file']), SCOPE, str(time.time_ns()))
            if (int(certificate['window_start_ns']) != window['start']
                    or int(certificate['window_end_ns']) != window['end']
                    or certificate['source_records'] != window['count']):
                raise ValueError('CAPTURE_DOES_NOT_MATCH_MANIFEST')
            extracted_at = time.monotonic()
            receipt = repo.publish(certificate, extracted,
                expected_publication_epoch=repo.source_status(SCOPE)['publication_epoch'])
            if receipt['status'] != 'PUBLISHED':
                raise RuntimeError('EXPECTED_FRESH_PUBLICATION')
            events.put(dict(stage='PUBLISHED', start_ns=str(window['start']),
                source_records=certificate['source_records'], extraction_seconds=extracted_at-began,
                publication_seconds=time.monotonic()-extracted_at))
            del extracted, certificate
    except BaseException as exc:
        events.put(dict(stage='ERROR', role='ingest', error_type=type(exc).__name__, sqlstate=getattr(exc,'sqlstate',None)));stop.set()
    finally:
        if db: db.close()
        finished.set()


def analyzer(config, events, stop, finished, analyzed, deadline):
    from userid_product.analysis.runner import run_one
    from userid_product.storage import Repository, StaleFence
    db = None
    try:
        db = connect(config); repo = Repository(db)
        events.put(dict(stage='ANALYSIS_CONNECTED', backend_pid=db.conn.info.backend_pid))
        while not stop.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError('FINITE_REPLAY_DEADLINE')
            began = time.monotonic()
            try:
                receipt = run_one(repo, SCOPE)
            except StaleFence:
                events.put(dict(stage='STALE_FENCE_RETRY'));continue
            if receipt['status'] == 'IDLE':
                if finished.is_set():
                    analyzed.set();return
                stop.wait(.2);continue
            if receipt['status'] == 'REFERENCE_REBUILD_REQUIRED' or receipt['status'].startswith('WAITING'):
                events.put(dict(stage=receipt['status']));stop.wait(1);continue
            if receipt['status'] != 'ANALYSIS_COMMITTED':
                raise RuntimeError('UNEXPECTED_ANALYSIS_RECEIPT')
            events.put(dict(stage='ANALYZED', start_ns=receipt['window_start_ns'],
                analysis_seconds=time.monotonic()-began, findings=receipt['findings'],
                actor_references=receipt.get('actor_references'), phase_seconds=receipt['phase_seconds']))
    except BaseException as exc:
        events.put(dict(stage='ERROR', role='analysis', error_type=type(exc).__name__, sqlstate=getattr(exc,'sqlstate',None)));stop.set()
    finally:
        if db: db.close()


def web(config, port, events, stop, ready):
    try:
        from userid_product.web import create_app
        from userid_product.web.config import WebConfig
        from userid_product.runtime.workers import serve_app
        app = create_app(WebConfig(config['dbname'], INSTANCE, SCOPE), config,
            secret_key='test-only-concurrent-offline-secret-32-bytes')
        serve_app(app, '127.0.0.1', port, stop, ready=ready.set)
    except BaseException as exc:
        events.put(dict(stage='ERROR', role='web', error_type=type(exc).__name__));stop.set()


def exercise(config, windows, *, max_seconds=1800):
    """Use separate OS processes for ingestion, analysis and Waitress."""
    import psutil
    from userid_product.storage import Repository
    from tools.profile_userid_history import profile
    if (config.get('host') != '127.0.0.1' or not config.get('dbname', '').startswith('p24_userid_test_')
            or type(max_seconds) is not int or not 30 <= max_seconds <= 7200):
        raise ValueError('BOUNDED_LOCAL_DISPOSABLE_REPLAY_REQUIRED')
    db = connect(config, bootstrap=True);db.migrate()
    repo = Repository(db);repo.create_source(SCOPE, str(windows[0]['start']))
    ctx = mp.get_context('spawn');stop=ctx.Event();finished=ctx.Event();analyzed=ctx.Event();ready=ctx.Event()
    events=ctx.Queue();until=time.monotonic()+max_seconds
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    workers = {
        'web':ctx.Process(target=web,args=(config,port,events,stop,ready)),
        'ingest':ctx.Process(target=producer,args=(config,windows,events,stop,finished,until)),
        'analysis':ctx.Process(target=analyzer,args=(config,events,stop,finished,analyzed,until)),
    }
    began=time.monotonic();http=[];receipts=[];pending=[];peaks=defaultdict(int);backend_pids={}
    http_lock=threading.Lock();clients=[]
    day=datetime.fromtimestamp(windows[-1]['start']/1e9, __import__('zoneinfo').ZoneInfo('Asia/Tehran')).strftime('%Y-%m-%d')
    paths=['/api/v1/status',f'/api/v1/cases?date={day}&days=30',f'/cases?date={day}&days=30']
    def client(index):
        n=index
        while not stop.is_set():
            path=paths[n%len(paths)];n+=1;started=time.monotonic();code=None;error=None
            try:
                with urlopen(f'http://127.0.0.1:{port}'+path,timeout=6) as response:
                    code=response.status;body=response.read(4_194_305)
                if len(body)>4_194_304:raise ValueError('HTTP_RESPONSE_BUDGET')
                if path.startswith('/api/') and json.loads(body).get('source_scope')!=SCOPE:
                    raise ValueError('HTTP_SCOPE_MISMATCH')
            except HTTPError as exc:
                code=exc.code;error='HTTP_ERROR'
            except Exception as exc:
                error=type(exc).__name__
            with http_lock:
                if len(http)>=200_000:
                    stop.set();return
                http.append(dict(path=path.split('?')[0],status=code,error=error,seconds=time.monotonic()-started))
            stop.wait(.5)
    def collect():
        while True:
            try:item=events.get_nowait()
            except queue.Empty:return
            if item['stage'].endswith('_CONNECTED'):
                backend_pids[item['stage'].split('_')[0].lower()]=item['backend_pid']
            else:receipts.append(item)
            if item['stage'] in ('PUBLISHED','ANALYZED','ERROR'):
                print(json.dumps(item),flush=True)
            if item['stage']=='ERROR':stop.set()
    try:
        workers['web'].start()
        if not ready.wait(15):raise RuntimeError('LOCAL_HTTP_DID_NOT_START')
        for role in ('analysis','ingest'):workers[role].start()
        for index in range(2):
            thread=threading.Thread(target=client,args=(index,),daemon=True);thread.start();clients.append(thread)
        while not analyzed.is_set() and not stop.is_set():
            if time.monotonic()>until:raise TimeoutError('FINITE_REPLAY_DEADLINE')
            collect()
            for role,process in workers.items():
                if process.pid:
                    try:peaks[role]=max(peaks[role],psutil.Process(process.pid).memory_info().rss)
                    except psutil.NoSuchProcess:pass
            for role,pid in backend_pids.items():
                try:peaks[role+'_postgres_backend']=max(peaks[role+'_postgres_backend'],psutil.Process(pid).memory_info().rss)
                except psutil.NoSuchProcess:pass
            row=db.conn.execute('SELECT count(*) FILTER(WHERE dirty_version<>acked_version) AS n FROM userid.windows WHERE source_scope=%s',(SCOPE,)).fetchone()
            pending.append(dict(elapsed_seconds=time.monotonic()-began,windows=row['n']))
            for role,process in workers.items():
                if process.exitcode is not None and not (role=='ingest' and finished.is_set() and process.exitcode==0):
                    if role!='analysis' or not analyzed.is_set():raise RuntimeError('REPLAY_PROCESS_EXITED_EARLY')
            stop.wait(.5)
        collect()
        if stop.is_set() or not analyzed.is_set():raise RuntimeError('CONCURRENT_REPLAY_DID_NOT_COMPLETE')
        measured=profile(repo,SCOPE)
        if not measured['all_analyses_current'] or measured['measured_windows']!=len(windows):
            raise RuntimeError('CURRENT_ANALYSIS_COVERAGE_NOT_PROVED')
        pairs=db.conn.execute('''SELECT w.start_ns,w.revision,
            (a.observed_at_ns-p.observed_at_ns)/1e9 AS seconds
            FROM userid.windows w
            JOIN userid.commit_observations p ON p.source_scope=w.source_scope AND p.start_ns=w.start_ns
                AND p.window_revision=w.revision AND p.kind='PUBLICATION'
            JOIN LATERAL (SELECT observed_at_ns FROM userid.commit_observations a
                WHERE a.source_scope=w.source_scope AND a.start_ns=w.start_ns AND a.window_revision=w.revision
                AND a.kind='ANALYSIS' AND a.observed_at_ns>=p.observed_at_ns ORDER BY a.observed_at_ns LIMIT 1) a ON true
            WHERE w.source_scope=%s ORDER BY w.start_ns''',(SCOPE,)).fetchall()
        if len(pairs)!=len(windows) or repo.select_work(SCOPE) is not None:
            raise RuntimeError('DURABLE_ACK_AND_QUEUE_PROGRESS_NOT_PROVED')
        count=lambda table:db.conn.execute(f'SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s',(SCOPE,)).fetchone()['n']
        source_records=sum(w['count'] for w in windows)
        if count('source_documents')!=source_records:raise RuntimeError('SOURCE_DOCUMENT_COUNT_MISMATCH')
        elapsed=time.monotonic()-began
        stop.set()
        for t in clients:t.join(timeout=8)
        grouped={path:[r for r in http if r['path']==path] for path in sorted({r['path'] for r in http})}
        web_metrics={path:dict(requests=len(rows),errors=sum(r['status']!=200 or r['error'] is not None for r in rows),
            p95_seconds=percentile([r['seconds'] for r in rows]),max_seconds=max(r['seconds'] for r in rows)) for path,rows in grouped.items()}
        if not http or any(row['errors'] for row in web_metrics.values()):raise RuntimeError('CONCURRENT_HTTP_REQUEST_FAILED')
        latencies=[float(row['seconds']) for row in pairs]
        if percentile(latencies)>=300:raise RuntimeError('SHORT_REPLAY_ACK_P95_EXCEEDED')
        findings=count('findings')
        return dict(status='OFFLINE_CONCURRENT_REPLAY_VERIFIED',elapsed_seconds=elapsed,source_windows=len(windows),
            source_minutes=len(windows)*5,source_records=source_records,logical_requests=count('requests'),findings=findings,
            source='Complete private capture files; production source not contacted',
            ingest_analysis_web_processes=True,waitress_threads=4,http_clients=2,http=web_metrics,
            publication_to_analysis_commit=dict(samples=len(pairs),p95_seconds=percentile(latencies),max_seconds=max(latencies),
                per_window=[dict(start_ns=str(r['start_ns']),revision=r['revision'],seconds=float(r['seconds'])) for r in pairs]),
            pending_queue=dict(peak_windows=max((r['windows'] for r in pending),default=0),final_windows=0,samples=len(pending)),
            process_rss_peak_bytes=dict(peaks),throughput_windows_per_hour=len(windows)*3600/elapsed,
            receipts=receipts,profile=measured,case_detail_load_measured=False,
            limitations=['Finite short replay, not an eight-hour pilot or representative 28-day capacity.',
                'File-backed extraction/publication; live ES transport and runtime supervisor/recheck scheduling are not benchmarked here.',
                'HTTP load uses status, case-list API and case-list HTML; case-detail/witness load is not measured.',
                'No human labels: findings do not establish precision or recall.',
                'RSS values are sampled per process and are not unique physical host memory.'])
    finally:
        stop.set()
        for t in clients:t.join(timeout=8)
        for p in workers.values():
            if p.pid:
                p.join(timeout=10)
                if p.is_alive():p.terminate();p.join(timeout=10)
        db.close();events.close();events.join_thread()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pg-bin',type=Path,required=True)
    parser.add_argument('--pg-share',type=Path,required=True)
    parser.add_argument('--pg-library-path',type=Path)
    parser.add_argument('--manifest',type=Path,required=True)
    parser.add_argument('--report',type=Path,required=True)
    parser.add_argument('--max-seconds',type=int,default=1800)
    args=parser.parse_args(argv);windows=plan(args.manifest)
    if os.name!='posix' or not 30<=args.max_seconds<=7200:parser.error('BOUNDED_LINUX_REPLAY_REQUIRED')
    import psycopg
    from tools.qualify_userid_storage import start_cluster,fingerprint
    from userid_product.runtime.version import verify
    cluster=Path(tempfile.mkdtemp(prefix='p24-userid-concurrent-'));server=None
    env=dict(os.environ)
    if args.pg_library_path:env['LD_LIBRARY_PATH']=str(args.pg_library_path)+os.pathsep+env.get('LD_LIBRARY_PATH','')
    with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    config=dict(host='127.0.0.1',port=port,user='p24_userid_test_owner',dbname='p24_userid_test_concurrent')
    log=(cluster/'server.log').open('w');success=False
    try:
        subprocess.run([str(args.pg_bin/'initdb'),'-D',str(cluster/'data'),'-L',str(args.pg_share),
            '--no-locale','--encoding=UTF8','--auth-local=trust','--auth-host=trust','-U',config['user']],
            env=env,stdout=log,stderr=subprocess.STDOUT,check=True)
        server,_=start_cluster(args.pg_bin,cluster/'data',config,env,port,log)
        with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as c:
            c.execute('CREATE DATABASE p24_userid_test_concurrent');version=c.execute('SHOW server_version').fetchone()[0]
        report=exercise(config,windows,max_seconds=args.max_seconds)
        report.update(postgresql_version=version,runtime=verify(),durable_state_fingerprint=fingerprint(config),
            harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            source_inputs=[dict(file=Path(w['file']).name,sha256=w['sha256']) for w in windows],
            real_28_day_capacity='NOT_RUN',labelled_accuracy='NOT_RUN',eight_hour_pilot='NOT_RUN',production_modified=False)
        args.report.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8');success=True
        print(json.dumps({k:report[k] for k in ('status','elapsed_seconds','source_windows','source_records','logical_requests','http','publication_to_analysis_commit','pending_queue','process_rss_peak_bytes')}),flush=True)
    finally:
        if server and server.poll() is None:
            os.killpg(server.pid,signal.SIGTERM)
            try:server.wait(timeout=10)
            except subprocess.TimeoutExpired:os.killpg(server.pid,signal.SIGKILL);server.wait(timeout=10)
        log.close()
        if success:shutil.rmtree(cluster)
        else:print(json.dumps(dict(status='DISPOSABLE_CLUSTER_RETAINED',path=str(cluster))),flush=True)


if __name__=='__main__':
    main()
