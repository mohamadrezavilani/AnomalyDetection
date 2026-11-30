"""Synthetic 28-day reference-reader stress in a fresh test database.

This measures the reader and queue with two active subjects and a deliberately
large service row. It is not representative production throughput or a pilot.
"""
from copy import deepcopy
import time
import tracemalloc
import uuid
from pathlib import Path
import threading
import psycopg
from psycopg import sql
from psycopg.types.json import Json
from compact_behavior.extract import canonical,digest
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from userid_product.analysis.summary import entities_digest
from userid_product.storage import Database,Repository,StorageError
from userid_product.storage.analysis import summary_digest
from tests.userid_analysis_fixtures import SCOPE,behavior,reference
from tests.userid_storage_fixtures import T,FIVE,hit,batch


def qualify(config):
    if not config['dbname'].startswith('p24_userid_test_'):raise ValueError('DISPOSABLE_TEST_DATABASE_REQUIRED')
    name='p24_userid_test_capacity_'+uuid.uuid4().hex[:12]
    with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as c:
        c.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    db=Database(dict(config,dbname=name),expected_database=name,instance_id='capacity-fixture',bootstrap=True)
    db.migrate();repo=Repository(db);policy=Policy();first=T-8064*FIVE
    repo.create_source(SCOPE,str(first))
    def publish(at,users,*,enumerate_targets=False,base_id=1):
        rows=[]
        for a,uid in enumerate(users):
            for n in range(2):
                rid=base_id+a*10+n;target=f'probe-{n}' if enumerate_targets and uid=='12' else 'ordinary'
                rows += [hit(uid,rid=rid,doc=f'{rid}-root',start=at),
                    hit(uid,rid=rid,doc=f'{rid}-input',start=at,message='Input:'+canonical(dict(Session='rotated-'+str(at),Parameters=dict(Identifier=target))))]
        certificate,extracted=batch(SCOPE,rows,start=at,seen=str(at+FIVE))
        repo.publish(certificate,extracted,expected_publication_epoch=repo.source_status(SCOPE)['publication_epoch'])
    publish(first,('32','33'))
    run_one(repo,SCOPE,policy)
    template=db.conn.execute('SELECT * FROM userid.analysis_windows WHERE source_scope=%s',(SCOPE,)).fetchone()
    entities={r['entity_id']:r['body'] for r in db.conn.execute('SELECT entity_id,body FROM userid.analysis_entities WHERE source_scope=%s',(SCOPE,))}
    service=next(row for row in entities.values() if row['kind']=='SERVICE')
    service['unused_capacity_padding']='x'*1_048_576
    summary=deepcopy(template['summary']);summary.pop('analysis_receipt',None)
    summary['entities_digest']=entities_digest(entities)
    db.conn.execute('UPDATE userid.analysis_windows SET summary=%s,summary_hash=%s WHERE source_scope=%s',
        (Json(summary),summary_digest(SUMMARY_VERSION,policy.model_version,summary),SCOPE))
    for eid,body in entities.items():
        db.conn.execute('UPDATE userid.analysis_entities SET body=%s,body_hash=%s WHERE source_scope=%s AND entity_id=%s',
            (Json(body),digest(body),SCOPE,eid))
    db.conn.execute('''INSERT INTO userid.windows(source_scope,start_ns,end_ns,certificate,document_digest,quarantine,
        capture_revision,revision,dirty_version,acked_version,published_at_ns)
        SELECT source_scope,start_ns+g*%s,end_ns+g*%s,
        jsonb_set(jsonb_set(certificate,'{window_start_ns}',to_jsonb((start_ns+g*%s)::text)),
            '{window_end_ns}',to_jsonb((end_ns+g*%s)::text)),document_digest,quarantine,1,1,1,1,published_at_ns
        FROM userid.windows CROSS JOIN generate_series(1,8063) g WHERE source_scope=%s AND start_ns=%s''',(FIVE,FIVE,FIVE,FIVE,SCOPE,first))
    prefix=canonical([SUMMARY_VERSION,policy.model_version])[:-1]+','
    db.conn.execute('''INSERT INTO userid.analysis_windows SELECT source_scope,start_ns+g*%s,revision,summary_revision,
        encode(sha256(convert_to(%s||replace(summary::text,%s,(start_ns+g*%s)::text)||']','UTF8')),'hex'),
        replace(summary::text,%s,(start_ns+g*%s)::text)::json,summary_version,model_version,source_epoch,reference_epoch,source_window_revision,analyzed_at_ns
        FROM userid.analysis_windows CROSS JOIN generate_series(1,8063) g WHERE source_scope=%s AND start_ns=%s''',
        (FIVE,prefix,str(first),FIVE,str(first),FIVE,SCOPE,first))
    db.conn.execute('''INSERT INTO userid.analysis_entities SELECT source_scope,start_ns+g*%s,entity_id,summary_revision,body,body_hash
        FROM userid.analysis_entities CROSS JOIN generate_series(1,8063) g WHERE source_scope=%s AND start_ns=%s''',(FIVE,SCOPE,first))
    for day in range(28):
        at=first+day*288*FIVE
        bodies=[behavior(100+day*100+a*10+n,uid,start=at,target=f'day-{day}-{n}' if uid=='12' and day>=22 else 'ordinary')
            for a,uid in enumerate(('12','13','32','33')) for n in range(2)]
        ref=reference(bodies,start=at,policy=policy);daily=ref['entities']
        # Historical witness DTOs are not fabricated in this summary-only
        # fixture. The evaluated target window has real extracted witnesses.
        for row in daily.values():
            for target in row['targets'].values():target['witnesses']=[]
        daily_service=next(row for row in daily.values() if row['kind']=='SERVICE')
        daily_service['unused_capacity_padding']='x'*1_048_576
        ref['summary']['entities_digest']=entities_digest(daily)
        db.conn.execute('UPDATE userid.analysis_windows SET summary=%s,summary_hash=%s WHERE source_scope=%s AND start_ns=%s',
            (Json(ref['summary']),summary_digest(SUMMARY_VERSION,policy.model_version,ref['summary']),SCOPE,at))
        for eid,body in daily.items():
            db.conn.execute('''INSERT INTO userid.analysis_entities VALUES(%s,%s,%s,1,%s,%s)
                ON CONFLICT(source_scope,start_ns,entity_id) DO UPDATE SET body=excluded.body,body_hash=excluded.body_hash''',
                (SCOPE,at,eid,Json(body),digest(body)))
    db.conn.execute('UPDATE userid.sources SET next_ns=%s WHERE source_scope=%s',(T,SCOPE))
    publish(T,('12','13'),enumerate_targets=True,base_id=900000)
    def rss(pid):
        try:
            for line in Path(f'/proc/{pid}/status').read_text().splitlines():
                if line.startswith('VmRSS:'):return int(line.split()[1])*1024
        except (FileNotFoundError,PermissionError):pass
        return None
    backend=db.conn.execute('SELECT pg_backend_pid() AS pid').fetchone()['pid']
    try:
        if 'postgres' not in Path(f'/proc/{backend}/comm').read_text():backend=None
    except (FileNotFoundError,PermissionError):backend=None
    import os
    peaks=[rss(os.getpid()),rss(backend) if backend else None];stop=threading.Event()
    def sample():
        while not stop.wait(.02):
            for i,pid in enumerate((os.getpid(),backend)):
                value=rss(pid) if pid else None
                if value is not None:peaks[i]=max(peaks[i] or 0,value)
    watcher=threading.Thread(target=sample,daemon=True);watcher.start()
    tracemalloc.start();started=time.perf_counter()
    work=repo.snapshot(SCOPE,str(T),model_version=policy.model_version,summary_version=SUMMARY_VERSION,
        reference_windows=8064,include_entities=True,analysis_policy=policy)
    decisions=[];result=evaluate(work,policy,observe=decisions.append)
    receipt=repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
    elapsed=time.perf_counter()-started;_,peak=tracemalloc.get_traced_memory();tracemalloc.stop()
    stop.set();watcher.join()
    weekly=[d for d in decisions if d['method']=='long_target_enumeration' and d['details']['horizon_windows']==2016]
    measurements=sorted((d['status'],d['observed'],len(d['witnesses'])) for d in weekly)
    if not any(s=='ANOMALY' and value==14 and witnesses for s,value,witnesses in measurements):raise RuntimeError('WEEKLY_ENUMERATION_NOT_PROVED')
    if not any(s=='NORMAL' and value==1 for s,value,_ in measurements):raise RuntimeError('WEEKLY_CONTROL_NOT_PROVED')
    full_rejected=False
    repo.request_reanalysis(SCOPE,str(T))
    try:
        repo.snapshot(SCOPE,str(T),model_version=policy.model_version,summary_version=SUMMARY_VERSION,reference_windows=8064,include_entities=True)
    except StorageError as e:
        if 'REFERENCE_SNAPSHOT_BYTES_BUDGET' not in str(e):raise
        full_rejected=True
    run_one(repo,SCOPE,policy)
    publish(T+FIVE,('13',),base_id=910000)
    following=run_one(repo,SCOPE,policy)
    idle=run_one(repo,SCOPE,policy)['status']=='IDLE'
    if not full_rejected or following['window_start_ns']!=str(T+FIVE) or not idle:raise RuntimeError('REFERENCE_CAPACITY_QUEUE_NOT_PROVED')
    db.close()
    return dict(status='SYNTHETIC_REFERENCE_READER_VERIFIED',reference_windows=len(work.references),
        full_reader_budget_rejected=full_rejected,large_service_body_bytes=len(canonical(service).encode()),
        read_stats=work.read_stats,analysis_seconds=elapsed,python_allocation_peak_bytes=peak,
        commit_lock_seconds=receipt['lock_seconds'],commit_lock_wait_seconds=receipt['lock_wait_seconds'],
        worker_rss_peak_bytes=peaks[0],database_backend_rss_peak_bytes=peaks[1],
        weekly=measurements,queue_advanced=True,queue_idle=True,
        limits='Two active target actors; generated summary fixtures, not real 28-day traffic, all-active-user throughput or an eight-hour pilot.')
