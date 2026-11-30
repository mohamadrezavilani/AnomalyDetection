"""Historical-IP density stress in a fresh disposable database.

Only synthetic summaries are cloned. This isolates reference selection and
queue progression; it is not a measurement of real traffic or 28-day capacity.
"""
import time
import uuid

import psycopg
from psycopg import sql
from compact_behavior.extract import canonical
from tests.userid_storage_fixtures import T,FIVE,hit,batch
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.runner import run_one
from userid_product.storage import Database,Repository


def qualify(config,*,networks=900,windows=288):
    if not config['dbname'].startswith('p24_userid_test_'):raise ValueError('DISPOSABLE_TEST_DATABASE_REQUIRED')
    if not 1<=networks<=900 or not 12<=windows<=288:raise ValueError('SYNTHETIC_NETWORK_PROFILE_BUDGET')
    name='p24_userid_test_network_'+uuid.uuid4().hex[:10]
    with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    db=None
    try:
        db=Database(dict(config,dbname=name),expected_database=name,instance_id='network-fixture',bootstrap=True)
        db.migrate();repo=Repository(db);policy=Policy();scope='p24:test:network-density';first=T-windows*FIVE
        repo.create_source(scope,str(first))
        def publish(at,docs):
            cert,extracted=batch(scope,docs,start=at,seen=str(at+FIVE))
            repo.publish(cert,extracted,expected_publication_epoch=repo.source_status(scope)['publication_epoch'])
        def refusal(at,n,ip):
            doc=hit(None,rid=n,doc=f'network-{n}',start=at,path='Core.v1/LoginByOTP',
                message='POST https://example.test/api HTTP/1.1 (G00002 | SessionIsNotValid)')
            doc['_source']['IP']=ip
            return doc
        publish(first,[refusal(first,100000+n,f'198.18.{n//254}.{n%254+1}') for n in range(networks)])
        assert run_one(repo,scope,policy)['status']=='ANALYSIS_COMMITTED'
        db.conn.execute('''INSERT INTO userid.windows(source_scope,start_ns,end_ns,certificate,document_digest,quarantine,
            capture_revision,revision,dirty_version,acked_version,published_at_ns)
            SELECT source_scope,start_ns+g*%s,end_ns+g*%s,
            jsonb_set(jsonb_set(certificate,'{window_start_ns}',to_jsonb((start_ns+g*%s)::text)),
                '{window_end_ns}',to_jsonb((end_ns+g*%s)::text)),document_digest,quarantine,1,1,1,1,published_at_ns
            FROM userid.windows CROSS JOIN generate_series(1,%s) g WHERE source_scope=%s AND start_ns=%s''',
            (FIVE,FIVE,FIVE,FIVE,windows-1,scope,first))
        prefix=canonical([SUMMARY_VERSION,policy.model_version])[:-1]+','
        db.conn.execute('''INSERT INTO userid.analysis_windows SELECT source_scope,start_ns+g*%s,revision,summary_revision,
            encode(sha256(convert_to(%s||replace(summary::text,%s,(start_ns+g*%s)::text)||']','UTF8')),'hex'),
            replace(summary::text,%s,(start_ns+g*%s)::text)::json,summary_version,model_version,source_epoch,reference_epoch,
            source_window_revision,analyzed_at_ns FROM userid.analysis_windows CROSS JOIN generate_series(1,%s) g
            WHERE source_scope=%s AND start_ns=%s''',(FIVE,prefix,str(first),FIVE,str(first),FIVE,windows-1,scope,first))
        db.conn.execute('''INSERT INTO userid.analysis_entities SELECT source_scope,start_ns+g*%s,entity_id,summary_revision,body,body_hash
            FROM userid.analysis_entities CROSS JOIN generate_series(1,%s) g WHERE source_scope=%s AND start_ns=%s''',
            (FIVE,windows-1,scope,first))
        db.conn.execute('UPDATE userid.sources SET next_ns=%s WHERE source_scope=%s',(T,scope))
        publish(T,[hit('12',rid=200000,doc='ordinary-root',start=T),
            hit('12',rid=200000,doc='ordinary-input',start=T,message='Input:{"Parameters":{"Identifier":"ordinary"}}')])
        started=time.perf_counter();ordinary=run_one(repo,scope,policy);ordinary_seconds=time.perf_counter()-started
        assert ordinary['status']=='ANALYSIS_COMMITTED' and repo.select_work(scope) is None
        assert ordinary['health']['invalid_session_attempts'].get('ANOMALY',0)==0
        # Reuse one historical IP, with enough actual timed refusals for a case.
        publish(T+FIVE,[refusal(T+FIVE+n*1_000_000_000,300000+n,'198.18.0.1') for n in range(120)])
        started=time.perf_counter();recurring=run_one(repo,scope,policy);recurring_seconds=time.perf_counter()-started
        assert recurring['status']=='ANALYSIS_COMMITTED' and repo.select_work(scope) is None
        finding=db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND window_ns=%s AND body->>'method'='invalid_session_attempts'",(scope,T+FIVE)).fetchone()['body']
        assert finding['status']=='ANOMALY' and finding['observed']==120 and finding['threshold']==100
        assert finding['reference']['windows']==windows and finding['reference']['samples']==windows-1
        assert finding['reference']['basis']=='PAST_DATA' and len(finding['witnesses'])>=3
        assert recurring['read_stats'][2]<windows*4
        return dict(status='SYNTHETIC_NETWORK_REFERENCE_VERIFIED',historical_networks=networks,reference_windows=windows,
            ordinary_seconds=ordinary_seconds,ordinary_read_stats=ordinary['read_stats'],ordinary_queue_idle=True,
            recurring_seconds=recurring_seconds,recurring_read_stats=recurring['read_stats'],recurring_queue_idle=True,
            observed=finding['observed'],threshold=finding['threshold'],reference=finding['reference'],
            witnesses=len(finding['witnesses']),reference_rows_limit=repo.limits.entity_rows,
            limits='Cloned synthetic history; no claim of production incidence or representative capacity.')
    finally:
        if db:db.close()
        with psycopg.connect(**dict(config,dbname='postgres'),autocommit=True) as admin:
            admin.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(name)))
