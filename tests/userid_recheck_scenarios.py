"""Native regressions for the four independent 7d6c5d9 recheck findings."""
from dataclasses import replace
import json

from contracts.userid.validate import key
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from userid_product.storage import Repository,StorageError,StaleFence
from userid_product.storage.protocol import FIVE
from .userid_storage_fixtures import T,hit

WATER='Services.v1/WaterBills'
DIMENSION=WATER+'::WaterBillID'


def inquiry(n,at,target,*,user='12',denied=False):
    route='Services.v1/InvoiceRegister' if denied else WATER
    code='G00010 | UserAccessObjectsDoesNotContainAccessObject' if denied else 'G00000 | Successful'
    rows=[hit(user,rid=n,doc=f'{n}-root',start=at,path=route,message=f'POST https://example.test/api HTTP/1.1 ({code})')]
    if denied:
        rows.append(hit(user,rid=n,doc=f'{n}-access',start=at,path='DBPath.pishkhan24.application.ud_prc_userSessionHasAccess',message='(SQL Parameters: @action=v1/WaterBills)'))
    if target is not None:
        rows.append(hit(user,rid=n,doc=f'{n}-input',start=at,path=route,message='Input:'+json.dumps({'Parameters':{'Identifier':target}})))
    return rows


class RecheckOracles:
    def test_recheck_recurring_actor_capacity_profiles_commit_and_advance(self):
        from tools.qualify_userid_dense import qualify
        for options in (dict(reference_windows=288,active=720),dict(reference_windows=8064,active=720,older_active=14)):
            report=qualify(self.config,**options)
            self.assertEqual(report['all_actors_published'],720)
            self.assertTrue(report['queue_advanced'] and report['queue_idle'])
            print(json.dumps(dict(stage='RECURRING_CAPACITY',**report)),flush=True)
    def recheck_work(self,at):
        return self.repo.snapshot(self.scope,str(at),model_version=self.policy.model_version,summary_version=SUMMARY_VERSION,
            reference_windows=self.policy.reference_windows,include_entities=True,analysis_policy=self.policy)

    def recheck_decision(self,at,method,horizon=1):
        work=self.recheck_work(at);seen=[];result=evaluate(work,self.policy,observe=seen.append)
        self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        decision=next(d for d in seen if d['method']==method and d['dimension']==DIMENSION and d['details']['horizon_windows']==horizon)
        return decision,result

    def test_recheck_unknown_target_inputs_stay_in_the_denominator(self):
        self.warm();at=T+12*FIVE
        self.publish([doc for n in range(100) for doc in inquiry(10000+n,at+10**9,'same' if n<12 else None,denied=True)],start=at)
        decision,result=self.recheck_decision(at,'target_diversity')
        self.assertEqual(decision['status'],'INSUFFICIENT_DATA')
        self.assertEqual((decision['details']['coverage_eligible'],decision['details']['coverage_total']),(12,100))
        counts=decision['details']['operation_counts']
        self.assertEqual((counts['requests'],counts['target_inputs'],counts['access_denied'],counts['executed']),(100,12,100,0))
        self.assertEqual(result.summary['counts']['ATTEMPT_ACCESS_DENIED'],100)
        self.assertEqual(result.summary['counts'].get('SERVICE_REQUESTS',0),0)

    def test_recheck_rolling_normal_requires_coverage_outside_the_known_peak_too(self):
        self.warm();at=T+12*FIVE
        self.publish([doc for n in range(100) for doc in inquiry(50000+n,
            at+(10**9 if n<12 else 200*10**9),'same' if n<12 else None,denied=True)],start=at)
        decision,_=self.recheck_decision(at,'target_diversity',2)
        self.assertEqual(decision['status'],'INSUFFICIENT_DATA')
        self.assertEqual(decision['reason_code'],'ROLLING_SEARCH_COVERAGE_UNAVAILABLE')
        self.assertIn('ROLLING_SEARCH_INPUTS_INCOMPLETE',decision['details']['limitations'])

    def test_recheck_long_diversity_represents_historical_targets_after_current_repetitions(self):
        self.policy=replace(Policy(),minimum_windows=2,minimum_samples=1,minimum_periods=1,minimum_period_samples=1,horizons=(2,))
        for w in range(8):
            at=T+w*FIVE
            self.publish(inquiry(60000+w,at+10**9,'baseline'),start=at)
            run_one(self.repo,self.scope,self.policy)
        at=T+8*FIVE
        self.publish([doc for n in range(13) for doc in inquiry(61000+n,at+10**9,'historical-'+str(n))],start=at)
        run_one(self.repo,self.scope,self.policy)
        self.publish([doc for n in range(64) for doc in inquiry(62000+n,at+FIVE+10**9,'current')],start=at+FIVE)
        decision,_=self.recheck_decision(at+FIVE,'long_target_enumeration',2)
        self.assertEqual((decision['status'],decision['observed']),('ANOMALY',14))
        keys=[w['behavior_key'] for w in decision['witnesses']]
        targets=self.db.conn.execute("SELECT count(DISTINCT body#>>'{features,input,data,inquiry_subjects_v1,WaterBillID}') AS n FROM userid.behaviors WHERE source_scope=%s AND behavior_key=ANY(%s)",(self.scope,keys)).fetchone()['n']
        self.assertEqual(targets,14)

    def test_recheck_rolling_scope_counts_and_html_exclude_later_control_request(self):
        self.warm();at=T+12*FIVE
        self.publish([doc for n in range(9) for doc in inquiry(9000+n,at+FIVE-(12-n)*10**9,'old-'+str(n),denied=True)],start=at)
        run_one(self.repo,self.scope,self.policy)
        self.publish(inquiry(9999,at+FIVE+10**9,'new')+inquiry(10000,at+2*FIVE-2*10**9,'outside-the-signal'),start=at+FIVE)
        decision,_=self.recheck_decision(at+FIVE,'target_diversity',2)
        self.assertEqual((decision['status'],decision['observed']),('ANOMALY',10))
        self.assertEqual(decision['details']['service_role'],'REQUESTED_OR_EXECUTED')
        self.assertEqual((decision['details']['coverage_eligible'],decision['details']['coverage_total']),(10,10))
        counts=decision['details']['operation_counts']
        self.assertEqual((counts['requests'],counts['access_denied'],counts['executed'],counts['reported_success']),(10,9,1,1))
        self.assertEqual(len(decision['witnesses']),10)
        from userid_product.web import create_app
        from userid_product.web.config import WebConfig
        from contracts.userid.http import validate_reply
        from .userid_web_fixtures import SECRET,DATE
        client=create_app(WebConfig(self.config['dbname'],'wp02-native-test',self.scope,reviewer='synthetic-operator'),self.config,secret_key=SECRET).test_client()
        listing=client.get('/api/v1/cases',query_string=dict(date=DATE,state='ALL',user_id='12')).get_json()
        validate_reply(listing)
        case_key=listing['data']['items'][0]['case_key']
        detail=client.get('/api/v1/cases/'+case_key).get_json();validate_reply(detail)
        stored=next(x['finding'] for x in detail['data']['findings'] if x['finding']['finding_key']==decision['finding_key'])
        self.assertEqual(stored['details']['operation_counts'],counts)
        page=client.get('/cases/'+case_key)
        self.assertEqual(page.status_code,200)
        html=page.get_data(as_text=True)
        self.assertIn('10 درخواست، 10 ورودی قابل‌شمارش، 9 رد دسترسی',html)
        self.assertIn('ترکیب اجرای خدمت و تلاش ردشده',html)

    def test_recheck_shared_target_samples_every_contributing_user(self):
        self.warm();at=T+12*FIVE
        ids=sorted(range(20000,20075),key=lambda n:key('userid-behavior-1',self.scope,f'{n:032x}'))
        self.publish([doc for i,n in enumerate(ids) for doc in inquiry(n,at+10**9,'same',user='12' if i<64 else str(100+i))],start=at)
        decision,_=self.recheck_decision(at,'shared_targets')
        self.assertEqual(decision['observed'],12)
        keys=[w['behavior_key'] for w in decision['witnesses']]
        users=self.db.conn.execute("SELECT count(DISTINCT body#>>'{identity,user_id}') AS n FROM userid.behaviors WHERE source_scope=%s AND behavior_key=ANY(%s)",(self.scope,keys)).fetchone()['n']
        self.assertEqual(users,12)

    def test_recheck_diversity_samples_every_distinct_target_before_repetitions(self):
        self.warm();at=T+12*FIVE
        ids=sorted(range(30000,30075),key=lambda n:key('userid-behavior-1',self.scope,f'{n:032x}'))
        self.publish([doc for i,n in enumerate(ids) for doc in inquiry(n,at+10**9,'same' if i<64 else 'other-'+str(i))],start=at)
        decision,_=self.recheck_decision(at,'target_diversity')
        self.assertEqual(decision['observed'],12)
        keys=[w['behavior_key'] for w in decision['witnesses']]
        targets=self.db.conn.execute("SELECT count(DISTINCT body#>>'{features,input,data,inquiry_subjects_v1,WaterBillID}') AS n FROM userid.behaviors WHERE source_scope=%s AND behavior_key=ANY(%s)",(self.scope,keys)).fetchone()['n']
        self.assertEqual(targets,12)

    def recheck_batches(self):
        self.policy=replace(Policy(),minimum_windows=2,minimum_samples=1)
        self.repo=Repository(self.db,limits=replace(self.repo.limits,reference_actor_batch=1))
        for w in range(3):
            at=T+w*FIVE
            self.publish([doc for n in range(3) for j in range(13 if w==2 else 1)
                for doc in inquiry(40000+w*1000+n*100+j,at+10**9,'target-'+str(j) if w==2 else 'same',user=str(120+n))],start=at)
            if w<2:run_one(self.repo,self.scope,self.policy)
        return at

    def test_recheck_actor_batches_equal_full_reader_and_commit_all_actors(self):
        at=self.recheck_batches();full=self.snapshot(at);projected=self.recheck_work(at)
        a=[];b=[];whole=evaluate(full,self.policy,observe=a.append);batched=evaluate(projected,self.policy,observe=b.append)
        normalize=lambda values:[{k:v for k,v in d.items() if k not in ('analyzed_at_ns','witnesses')} for d in values]
        self.assertEqual(len(a),len(b))
        for i,(left,right) in enumerate(zip(normalize(a),normalize(b))):
            for name in left:
                self.assertEqual(left[name],right[name],f"decision {i}: {left['method']} horizon {left['details']['horizon_windows']} field {name}")
        # Unassessed periods can carry different bounded contextual samples;
        # actual findings, including every selected witness, must match exactly.
        findings=lambda values:[{k:v for k,v in d.items() if k!='analyzed_at_ns'} for d in values]
        self.assertTrue(whole.findings)
        self.assertEqual(findings(whole.findings),findings(batched.findings))
        self.assertEqual(whole.entities,batched.entities)
        self.assertEqual(projected.actor_references.stats['completed_batches'],3)
        self.assertEqual(projected.actor_references.stats['loaded_rows'],6)
        self.assertTrue(all(not any(e.startswith('ACTOR:') for e in r['entities']) for r in projected.references))
        self.repo.commit_analysis(projected,batched.summary,batched.findings,entities=batched.entities)
        self.assertEqual(run_one(self.repo,self.scope,self.policy)['status'],'IDLE')

    def test_recheck_interrupted_batch_never_acks_and_fresh_run_finishes(self):
        at=self.recheck_batches();work=self.recheck_work(at)
        def interrupt(_):raise RuntimeError('synthetic-interruption-after-first-actor-batch')
        with self.assertRaisesRegex(RuntimeError,'synthetic-interruption'):
            evaluate(work,self.policy,observe=interrupt)
        self.assertFalse(work.actor_references.verified())
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(at))
        count=self.db.conn.execute('SELECT count(*) AS n FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s',(self.scope,at)).fetchone()['n']
        self.assertEqual(count,0)
        receipt=run_one(self.repo,self.scope,self.policy)
        self.assertEqual(receipt['status'],'ANALYSIS_COMMITTED')
        self.assertEqual(receipt['actor_references']['completed_batches'],3)
        self.assertEqual(run_one(self.repo,self.scope,self.policy)['status'],'IDLE')

    def test_recheck_changed_evicted_actor_batch_is_rejected_before_ack(self):
        at=self.recheck_batches();work=self.recheck_work(at);result=evaluate(work,self.policy)
        actor=work.actor_references.batches[0][0]
        self.db.conn.execute("UPDATE userid.analysis_entities SET body_hash=repeat('a',64) WHERE source_scope=%s AND start_ns=%s AND entity_id=%s",(self.scope,T,actor))
        with self.assertRaisesRegex(StaleFence,'REFERENCE_ACTOR_BATCH_CHANGED'):
            self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(at))

    def test_recheck_change_between_actor_preflight_and_load_is_rejected(self):
        at=self.recheck_batches();work=self.recheck_work(at)
        actor=work.actor_references.batches[0][0]
        self.db.conn.execute("UPDATE userid.analysis_entities SET body_hash=repeat('b',64) WHERE source_scope=%s AND start_ns=%s AND entity_id=%s",(self.scope,T,actor))
        with self.assertRaisesRegex(StaleFence,'REFERENCE_ACTOR_BATCH_CHANGED'):
            evaluate(work,self.policy)
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(at))

    def test_recheck_modified_resident_actor_projection_is_rejected(self):
        at=self.recheck_batches();work=self.recheck_work(at);modified=False
        def mutate(_):
            nonlocal modified
            if modified:return
            for ref in work.references:
                old=next((row for row in ref['entities'].values() if row['kind']=='ACTOR'),None)
                if old is not None:old['count']+=1000;modified=True;return
        with self.assertRaisesRegex(StorageError,'REFERENCE_ENTITY_SNAPSHOT_MUTATED'):
            evaluate(work,self.policy,observe=mutate)
        self.assertTrue(modified)
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(at))

    def test_recheck_actor_stream_cannot_be_rebound_to_a_copied_reference_graph(self):
        from copy import deepcopy
        at=self.recheck_batches();work=self.recheck_work(at)
        with self.assertRaisesRegex(StorageError,'REFERENCE_ACTOR_SNAPSHOT_REQUIRED'):
            evaluate(replace(work,references=tuple(deepcopy(list(work.references)))),self.policy)
        self.assertEqual(run_one(self.repo,self.scope,self.policy)['status'],'ANALYSIS_COMMITTED')

    def test_recheck_actual_sigkill_mid_batch_leaves_no_partial_publication(self):
        import subprocess,sys,tempfile,time
        from pathlib import Path
        at=self.recheck_batches()
        program='''
import os,sys,time
from pathlib import Path
from psycopg.conninfo import conninfo_to_dict
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.engine import evaluate
from userid_product.storage import Database,Repository
from userid_product.storage.protocol import StorageLimits
cfg=conninfo_to_dict(os.environ['P24_USERID_TEST_DSN'])
db=Database(cfg,expected_database=cfg['dbname'],instance_id='wp02-native-test')
repo=Repository(db,limits=StorageLimits(reference_actor_batch=1))
policy=Policy(minimum_windows=2,minimum_samples=1)
work=repo.snapshot(sys.argv[1],sys.argv[2],model_version=policy.model_version,summary_version=SUMMARY_VERSION,
    reference_windows=policy.reference_windows,include_entities=True,analysis_policy=policy)
def loaded(_):
    Path(sys.argv[3]).write_text('first actor batch read; no commit')
    time.sleep(30)
evaluate(work,policy,observe=loaded)
'''
        with tempfile.TemporaryDirectory(prefix='userid-batch-interruption-') as folder:
            marker=Path(folder)/'ready';log=Path(folder)/'worker.log'
            with log.open('wb') as output:
                process=subprocess.Popen([sys.executable,'-B','-c',program,self.scope,str(at),str(marker)],stdout=output,stderr=subprocess.STDOUT)
                try:
                    deadline=time.monotonic()+15
                    while not marker.exists() and process.poll() is None and time.monotonic()<deadline:time.sleep(.05)
                    self.assertTrue(marker.exists(),log.read_text(errors='replace')[-2000:])
                    process.kill();process.wait(timeout=10)
                finally:
                    if process.poll() is None:process.kill();process.wait(timeout=10)
        count=self.db.conn.execute('SELECT count(*) AS n FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s',(self.scope,at)).fetchone()['n']
        self.assertEqual(count,0)
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(at))
        receipt=run_one(self.repo,self.scope,self.policy)
        self.assertEqual(receipt['status'],'ANALYSIS_COMMITTED')
        self.assertEqual(receipt['actor_references']['completed_batches'],3)
        self.assertEqual(run_one(self.repo,self.scope,self.policy)['status'],'IDLE')
