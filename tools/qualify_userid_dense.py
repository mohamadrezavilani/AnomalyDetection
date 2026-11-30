"""Bounded-reader stress with recurring users, not a production capacity claim.

Historical summaries are generated templates. The first profile reproduces the
reviewer's 720 recurring users / 288 windows. The second spans 28 days: 14
recurring users first, then 720 recurring users for the last day. Neither is a
measurement of actual 28-day traffic or an accuracy/throughput certificate.
"""
from contextlib import contextmanager
import os
from pathlib import Path
import threading
import time
import uuid

import psycopg
from psycopg import sql
from compact_behavior.extract import canonical
from tests.userid_storage_fixtures import T,FIVE,hit,batch
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.runner import run_one
from userid_product.storage import Database,Repository


def _rss(pid):
    try:return int((Path('/proc')/str(pid)/'statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
    except (OSError,ValueError,IndexError):return None


def _parent(pid):
    try:
        return int(next(line.split()[1] for line in (Path('/proc')/str(pid)/'status').read_text().splitlines() if line.startswith('PPid:')))
    except (OSError,ValueError,StopIteration):return None


@contextmanager
def memory(db):
    # Container backend PIDs are not host PIDs. Only sample a backend whose
    # postmaster belongs to this test process's parent (the local harness).
    backend=db.conn.info.backend_pid;postmaster=_parent(backend)
    owned=postmaster is not None and _parent(postmaster)==os.getppid()
    peaks=dict(worker_rss_peak_bytes=0,database_backend_rss_peak_bytes=None)
    stop=threading.Event()
    def sample():
        while not stop.is_set():
            value=_rss(os.getpid())
            if value is not None:peaks['worker_rss_peak_bytes']=max(peaks['worker_rss_peak_bytes'],value)
            value=_rss(backend) if owned else None
            if value is not None:peaks['database_backend_rss_peak_bytes']=max(peaks['database_backend_rss_peak_bytes'] or 0,value)
            stop.wait(.05)
    thread=threading.Thread(target=sample,daemon=True);thread.start()
    try:yield peaks
    finally:stop.set();thread.join(timeout=2)


def qualify(config,*,reference_windows=288,active=720,older_active=None,recent_dense_windows=288):
    if not config['dbname'].startswith('p24_userid_test_'):raise ValueError('DISPOSABLE_TEST_DATABASE_REQUIRED')
    if not 1<=active<=2000 or not 1<=reference_windows<=8064:raise ValueError('SYNTHETIC_PROFILE_BUDGET')
    older_active=active if older_active is None else older_active
    if not 1<=older_active<=active:raise ValueError('SYNTHETIC_ACTOR_RANGE')
    name='p24_userid_test_dense_'+uuid.uuid4().hex[:10]
    with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    db=None
    try:
        db=Database(dict(config,dbname=name),expected_database=name,instance_id='dense-fixture',bootstrap=True)
        db.migrate();repo=Repository(db);policy=Policy();scope='p24:test:recurring-density'
        first=T-reference_windows*FIVE
        repo.create_source(scope,str(first))
        def publish(at,users,base):
            docs=[]
            for i in range(users):
                rid=base+i;uid=str(12000+i)
                docs.extend((hit(uid,rid=rid,doc=f'{rid}-root',start=at),
                    hit(uid,rid=rid,doc=f'{rid}-input',start=at,message='Input:{"Parameters":{"Identifier":"one"}}')))
            certificate,extracted=batch(scope,docs,start=at,seen=str(at+FIVE))
            repo.publish(certificate,extracted,expected_publication_epoch=repo.source_status(scope)['publication_epoch'])
        def clone(seed,copies):
            if not copies:return
            db.conn.execute('''INSERT INTO userid.windows(source_scope,start_ns,end_ns,certificate,document_digest,quarantine,capture_revision,
                revision,dirty_version,acked_version,published_at_ns)
                SELECT source_scope,start_ns+g*%s,end_ns+g*%s,
                jsonb_set(jsonb_set(certificate,'{window_start_ns}',to_jsonb((start_ns+g*%s)::text)),
                '{window_end_ns}',to_jsonb((end_ns+g*%s)::text)),document_digest,quarantine,1,1,1,1,published_at_ns
                FROM userid.windows CROSS JOIN generate_series(1,%s) g WHERE source_scope=%s AND start_ns=%s''',
                (FIVE,FIVE,FIVE,FIVE,copies,scope,seed))
            prefix=canonical([SUMMARY_VERSION,policy.model_version])[:-1]+','
            db.conn.execute('''INSERT INTO userid.analysis_windows SELECT source_scope,start_ns+g*%s,revision,summary_revision,
                encode(sha256(convert_to(%s||replace(summary::text,%s,(start_ns+g*%s)::text)||']','UTF8')),'hex'),
                replace(summary::text,%s,(start_ns+g*%s)::text)::json,summary_version,model_version,source_epoch,
                reference_epoch,source_window_revision,analyzed_at_ns FROM userid.analysis_windows CROSS JOIN generate_series(1,%s) g
                WHERE source_scope=%s AND start_ns=%s''',(FIVE,prefix,str(seed),FIVE,str(seed),FIVE,copies,scope,seed))
            db.conn.execute('''INSERT INTO userid.analysis_entities SELECT source_scope,start_ns+g*%s,entity_id,summary_revision,body,body_hash
                FROM userid.analysis_entities CROSS JOIN generate_series(1,%s) g WHERE source_scope=%s AND start_ns=%s''',
                (FIVE,copies,scope,seed))
        prepared=time.perf_counter()
        dense=min(reference_windows,recent_dense_windows)
        old=reference_windows-dense if older_active!=active else 0
        first_users=older_active if old else active
        publish(first,first_users,100000)
        assert run_one(repo,scope,policy)['status']=='ANALYSIS_COMMITTED'
        clone(first,(old if old else reference_windows)-1)
        if old:
            dense_start=first+old*FIVE
            db.conn.execute('UPDATE userid.sources SET next_ns=%s WHERE source_scope=%s',(dense_start,scope))
            publish(dense_start,active,200000)
            assert run_one(repo,scope,policy)['status']=='ANALYSIS_COMMITTED'
            clone(dense_start,dense-1)
        at=first+reference_windows*FIVE
        db.conn.execute('UPDATE userid.sources SET next_ns=%s WHERE source_scope=%s',(at,scope))
        publish(at,active,300000)
        fixture_seconds=time.perf_counter()-prepared
        started=time.perf_counter()
        with memory(db) as peak:
            receipt=run_one(repo,scope,policy)
        elapsed=time.perf_counter()-started
        assert receipt['status']=='ANALYSIS_COMMITTED'
        assert sum(receipt['health']['actor_rate'].values())==active
        actors=db.conn.execute("SELECT count(*) AS n FROM userid.analysis_entities WHERE source_scope=%s AND start_ns=%s AND entity_id LIKE 'ACTOR:%%'",(scope,at)).fetchone()['n']
        assert actors==active
        stats=receipt['actor_references']
        assert stats['completed_batches']==stats['batches'] and stats['actors']==active
        assert stats['peak_retained_bytes']<=repo.limits.extraction.total_state_bytes
        assert repo.select_work(scope) is None
        # A real extracted next window proves queue progression independently
        # of the heavy-window benchmark (one recurring actor, stated below).
        publish(at+FIVE,1,400000)
        next_receipt=run_one(repo,scope,policy)
        assert next_receipt['status']=='ANALYSIS_COMMITTED' and repo.select_work(scope) is None
        return dict(status='SYNTHETIC_RECURRING_ACTORS_VERIFIED',reference_windows=reference_windows,
            current_actors=active,older_actors=older_active,recent_dense_windows=dense if old else reference_windows,
            fixture_preparation_seconds=fixture_seconds,analysis_seconds=elapsed,phase_seconds=receipt['phase_seconds'],
            actor_references=stats,read_stats=receipt['read_stats'],lock_seconds=receipt['lock_seconds'],
            lock_wait_seconds=receipt['lock_wait_seconds'],**peak,all_actors_published=actors,
            queue_advanced=True,queue_idle=True,next_window_actors=1,next_phase_seconds=next_receipt['phase_seconds'],
            limits='Synthetic cloned historical summaries; not real 28-day ingestion, representative recurrence, labelled accuracy, total host RAM or an eight-hour concurrent pilot.')
    finally:
        if db:db.close()
        with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as admin:
            admin.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(name)))
