"""Native end-to-end extraction -> storage -> detectors -> atomic ACK tests."""
from copy import deepcopy
from dataclasses import replace
import os
import json
import unittest
import uuid

from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Json
from compact_behavior.extract import digest,iso
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from userid_product.storage import Database,Repository,StorageError,StaleFence
from userid_product.storage.protocol import FIVE,StorageLimits
from .userid_storage_fixtures import T,SEEN,batch,hit
from .userid_recheck_scenarios import RecheckOracles
from .userid_recheck_9058 import Recheck9058Oracles
from .userid_recheck_bf170 import RecheckBf170Oracles


class NativeAnalysis(RecheckBf170Oracles,Recheck9058Oracles,RecheckOracles,unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not os.environ.get("P24_USERID_TEST_DSN"):raise RuntimeError("P24_USERID_TEST_DSN_REQUIRED_NO_SKIP")
        cls.config=conninfo_to_dict(os.environ["P24_USERID_TEST_DSN"])
        if not cls.config["dbname"].startswith("p24_userid_test_"):raise RuntimeError("ISOLATED_TEST_DATABASE_REQUIRED")
        db=cls.open(bootstrap=True);db.migrate();db.close()

    @classmethod
    def open(cls,*,bootstrap=False):
        return Database(cls.config,expected_database=cls.config["dbname"],instance_id="wp02-native-test",bootstrap=bootstrap)

    def setUp(self):
        self.db=self.open();self.repo=Repository(self.db);self.scope="p24:ad:"+uuid.uuid4().hex
        self.repo.create_source(self.scope,str(T));self.policy=Policy()

    def tearDown(self):self.db.close()

    def test_timing_pairs_pin_current_analysis_and_never_fill_missing_receipts(self):
        from userid_product.storage.timing import timing_query,timing_summary
        self.publish(self.rows(1),start=T)
        self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')
        self.repo.request_reanalysis(self.scope,str(T))
        self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')
        self.db.conn.execute("""UPDATE userid.commit_observations a SET observed_at_ns=p.observed_at_ns+
            CASE a.analysis_revision WHEN 1 THEN 200000000 ELSE 1600000000 END
            FROM userid.commit_observations p WHERE a.source_scope=%s AND a.kind='ANALYSIS'
            AND p.source_scope=a.source_scope AND p.start_ns=a.start_ns AND p.window_revision=a.window_revision AND p.kind='PUBLICATION'""",(self.scope,))
        rows=self.db.conn.execute(*timing_query(self.scope)).fetchall();timing=timing_summary(rows)
        self.assertEqual(rows[0]['analysis_revision'],2)
        self.assertAlmostEqual(timing['first_analysis']['p95_seconds'],.2)
        self.assertAlmostEqual(timing['current_analysis']['p95_seconds'],1.6)
        other=Database(self.config,expected_database=self.config['dbname'],instance_id='wp02-native-test',lock_ms=100)
        self.addCleanup(other.close);self.repo.request_reanalysis(self.scope,str(T))
        with self.repo.transaction():
            self.db.conn.execute('LOCK TABLE userid.commit_observations IN ACCESS EXCLUSIVE MODE')
            receipt=run_one(Repository(other),self.scope)
        self.assertEqual(receipt['status'],'ANALYSIS_COMMITTED');self.assertIsNone(receipt['committed_at_ns'])
        self.assertIsNone(self.repo.select_work(self.scope))
        rows=self.db.conn.execute(*timing_query(self.scope)).fetchall();timing=timing_summary(rows)
        self.assertEqual(rows[0]['analysis_revision'],3);self.assertIsNone(rows[0]['seconds'])
        self.assertEqual(timing['current_analysis']['measurement_status'],'UNMEASURED')
        self.assertEqual((timing['current_analysis']['samples'],timing['current_analysis']['unmeasured_windows']),(0,1))
        self.assertIsNone(timing['p95_seconds']);self.assertAlmostEqual(timing['first_analysis']['p95_seconds'],.2)
        self.db.conn.execute("DELETE FROM userid.commit_observations WHERE source_scope=%s AND kind='ANALYSIS' AND analysis_revision=1",(self.scope,))
        timing=timing_summary(self.db.conn.execute(*timing_query(self.scope)).fetchall())
        self.assertIsNone(timing['first_analysis']['p95_seconds'])
        self.assertEqual(timing['first_analysis']['unmeasured_windows'],1)

    def test_timing_current_revision_is_unmeasured_while_reanalysis_is_pending(self):
        from userid_product.storage.timing import timing_query,timing_summary
        self.publish(self.rows(1),start=T);run_one(self.repo,self.scope)
        self.repo.request_reanalysis(self.scope,str(T))
        timing=timing_summary(self.db.conn.execute(*timing_query(self.scope)).fetchall())
        self.assertEqual(timing['first_analysis']['samples'],1)
        self.assertEqual(timing['current_analysis']['samples'],0)
        self.assertIsNone(timing['latest_analysis']['seconds'])

    def test_timing_does_not_reuse_receipts_from_an_older_input_revision(self):
        from userid_product.storage.timing import timing_query,timing_summary
        self.publish(self.rows(1),start=T);run_one(self.repo,self.scope)
        self.publish(self.rows(2),start=T)
        rows=self.db.conn.execute(*timing_query(self.scope)).fetchall()
        self.assertEqual(rows[0]['revision'],2);self.assertIsNone(rows[0]['seconds']);self.assertIsNone(rows[0]['first_seconds'])
        run_one(self.repo,self.scope)
        rows=self.db.conn.execute(*timing_query(self.scope)).fetchall()
        self.assertEqual(rows[0]['first_analysis_revision'],rows[0]['analysis_revision'])
        self.assertEqual(rows[0]['first_seconds'],rows[0]['seconds'])
        self.assertEqual(timing_summary(rows)['current_analysis']['measurement_status'],'MEASURED')

    def test_analysis_waits_for_publication_lock_without_ack_and_continues(self):
        self.publish(self.rows(2),start=T)
        blocked=Database(self.config,expected_database=self.config['dbname'],instance_id='wp02-native-test',lock_ms=100)
        self.addCleanup(blocked.close)
        with self.repo.transaction():
            self.repo._lock(self.scope)
            self.assertEqual(run_one(Repository(blocked),self.scope),{'status':'WAITING_FOR_SOURCE_LOCK'})
            self.assertIsNotNone(self.repo.select_work(self.scope))
            self.assertEqual(self.db.conn.execute('SELECT count(*) AS n FROM userid.analysis_windows WHERE source_scope=%s',(self.scope,)).fetchone()['n'],0)
        self.assertEqual(run_one(Repository(blocked),self.scope)['status'],'ANALYSIS_COMMITTED')
        self.publish(self.rows(1,start=T+FIVE,first=100),start=T+FIVE)
        self.assertEqual(run_one(Repository(blocked),self.scope)['window_start_ns'],str(T+FIVE))
        self.assertIsNone(self.repo.select_work(self.scope))

    def rows(self,count=12,*,start=T,unique=False,uid="12",first=1):
        rows=[]
        for n in range(count):
            rid=first+n;value=str(n) if unique else "synthetic-bill"
            rows += [hit(uid,rid=rid,doc=f"{rid}-root",start=start),hit(uid,rid=rid,doc=f"{rid}-input",start=start,message='Input:{"Parameters":{"Identifier":"'+value+'"}}')]
        return rows

    def publish(self,rows,*,start=T):
        cert,extracted=batch(self.scope,rows,start=start,seen=str(max(int(SEEN),start+FIVE)))
        return self.repo.publish(cert,extracted,expected_publication_epoch=self.repo.source_status(self.scope)["publication_epoch"])

    def snapshot(self,start):
        return self.repo.snapshot(self.scope,str(start),model_version=self.policy.model_version,summary_version=SUMMARY_VERSION,
                                  reference_windows=self.policy.reference_windows,include_entities=True)

    def warm(self):
        for w in range(12):
            self.publish(self.rows(start=T+w*FIVE,first=1+w*100),start=T+w*FIVE)
            self.assertEqual(run_one(self.repo,self.scope)["status"],"ANALYSIS_COMMITTED")

    def test_review_summary_from_empty_input_cannot_ack_nonempty_snapshot(self):
        self.publish(self.rows(1))
        original=self.snapshot(T)
        wrong=evaluate(replace(original,behaviors=(),behavior_manifest=()))
        with self.assertRaisesRegex(StorageError,"ANALYSIS_INPUT_RECEIPT_MISMATCH"):
            self.repo.commit_analysis(original,wrong.summary,wrong.findings,entities=wrong.entities)
        self.assertEqual(self.repo.select_work(self.scope)['start_ns'],str(T))
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.analysis_windows WHERE source_scope=%s",(self.scope,)).fetchone()['n'],0)
        self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')

    def test_review_verified_refused_targets_commit_and_queue_advances(self):
        self.warm();at=T+12*FIVE;rows=[]
        for n in range(12):
            rid=2000+n
            rows += [hit(rid=rid,doc=f'{rid}-root',start=at,path='Services.v1/InvoiceRegister',message='POST https://example.test/api HTTP/1.1 (G00010 | UserAccessObjectsDoesNotContainAccessObject)'),
                hit(rid=rid,doc=f'{rid}-action',start=at,path='DBPath.pishkhan24.application.ud_prc_userSessionHasAccess',message='(SQL Parameters: @action=v1/WaterBills)'),
                hit(rid=rid,doc=f'{rid}-input',start=at,path='Services.v1/InvoiceRegister',message='Input:'+json.dumps(dict(Parameters=dict(Identifier=str(n)))))]
        self.publish(rows,start=at)
        receipt=run_one(self.repo,self.scope)
        self.assertEqual(receipt['status'],'ANALYSIS_COMMITTED')
        finding=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND window_ns=%s AND body->>'method'='target_diversity' AND body->'details'->>'horizon_windows'='1'",(self.scope,at)).fetchone()['body']
        self.assertEqual(finding['observed'],12)
        summary=self.db.conn.execute("SELECT summary FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s",(self.scope,at)).fetchone()['summary']
        self.assertEqual(summary['counts'].get('SERVICE_REQUESTS',0),0)
        self.publish(self.rows(1,start=at+FIVE,first=9000),start=at+FIVE)
        self.assertEqual(run_one(self.repo,self.scope)['window_start_ns'],str(at+FIVE))

    def test_review_identical_reanalysis_does_not_queue_all_consumers(self):
        self.warm()
        before=self.db.conn.execute("SELECT start_ns,summary_revision FROM userid.analysis_windows WHERE source_scope=%s ORDER BY start_ns",(self.scope,)).fetchall()
        self.repo.request_reanalysis(self.scope,str(T))
        pending=self.db.conn.execute("SELECT start_ns FROM userid.windows WHERE source_scope=%s AND dirty_version>acked_version ORDER BY start_ns",(self.scope,)).fetchall()
        self.assertEqual(pending,[dict(start_ns=T)])
        self.assertEqual(run_one(self.repo,self.scope)['window_start_ns'],str(T))
        self.assertEqual(run_one(self.repo,self.scope)['status'],'IDLE')
        after=self.db.conn.execute("SELECT start_ns,summary_revision FROM userid.analysis_windows WHERE source_scope=%s ORDER BY start_ns",(self.scope,)).fetchall()
        self.assertEqual(before,after)

    def test_review_selective_reference_reader_matches_complete_reader(self):
        self.warm();at=T+12*FIVE;self.publish(self.rows(30,start=at,unique=True,first=2000),start=at)
        complete=self.snapshot(at)
        projected=self.repo.snapshot(self.scope,str(at),model_version=self.policy.model_version,
            summary_version=SUMMARY_VERSION,reference_windows=self.policy.reference_windows,include_entities=True,analysis_policy=self.policy)
        full_decisions=[];small_decisions=[]
        full=evaluate(complete,observe=full_decisions.append);small=evaluate(projected,observe=small_decisions.append)
        # Bounded historical witness samples may differ; every measurement,
        # threshold, status and effective-reference count must be identical.
        semantic=lambda summary:{k:v for k,v in summary.items() if k not in ('analysis_receipt','decision_digest')}
        self.assertEqual(semantic(full.summary),semantic(small.summary))
        measured=lambda decisions:[{k:v for k,v in d.items() if k not in ('analyzed_at_ns','witnesses')} for d in decisions]
        self.assertEqual(measured(full_decisions),measured(small_decisions))
        clean=lambda findings:[{k:v for k,v in finding.items() if k!='analyzed_at_ns'} for finding in findings]
        self.assertEqual(clean(full.findings),clean(small.findings))
        altered=deepcopy(projected.long_metrics)
        first=next(iter(next(iter(altered.values())).values()));first['observed']=999
        wrong=evaluate(replace(projected,long_metrics=altered))
        with self.assertRaisesRegex(StorageError,'ANALYSIS_INPUT_RECEIPT_MISMATCH'):
            self.repo.commit_analysis(projected,wrong.summary,wrong.findings,entities=wrong.entities)
        from userid_product.storage.projection import seal
        forged=replace(projected,long_metrics=altered)
        forged=replace(forged,projection_digest=seal(forged))
        wrong=evaluate(forged)
        with self.assertRaisesRegex(StorageError,'REFERENCE_ENTITY_SNAPSHOT_MUTATED'):
            self.repo.commit_analysis(forged,wrong.summary,wrong.findings,entities=wrong.entities)
        self.assertEqual(self.repo.commit_analysis(projected,small.summary,small.findings,entities=small.entities)['status'],'ANALYSIS_COMMITTED')

    def test_review_reference_reader_handles_8064_windows_and_advances(self):
        from tools.qualify_userid_capacity import qualify
        report=qualify(self.config)
        self.assertEqual(report['reference_windows'],8064)
        self.assertTrue(report['queue_advanced'] and report['queue_idle'])
        print(json.dumps(dict(stage='REFERENCE_CAPACITY',**report)))

    def test_review_repeated_target_pins_the_actual_bill_value_and_requests(self):
        from contracts.userid.validate import key
        from userid_product.web.witnesses import subjects
        self.warm();at=T+12*FIVE
        identifiers=sorted(range(2000,2104),key=lambda n:key('userid-behavior-1',self.scope,f'{n:032x}'))
        expected=set(identifiers[64:]);rows=[]
        for n,rid in enumerate(identifiers):
            value='winning-water-id' if rid in expected else f'one-off-{n}'
            rows += [hit(rid=rid,doc=f'{rid}-root',start=at),hit(rid=rid,doc=f'{rid}-input',start=at,message='Input:'+json.dumps(dict(Parameters=dict(Identifier=value))))]
        self.publish(rows,start=at);run_one(self.repo,self.scope)
        finding=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND window_ns=%s AND body->>'method'='repeated_target' AND body->'details'->>'horizon_windows'='1'",(self.scope,at)).fetchone()['body']
        self.assertEqual(finding['observed'],40);self.assertGreaterEqual(len(finding['witnesses']),3)
        for witness in finding['witnesses']:
            body=self.db.conn.execute('SELECT body FROM userid.behaviors WHERE source_scope=%s AND behavior_key=%s',(self.scope,witness['behavior_key'])).fetchone()['body']
            self.assertIn(int(body['request_id'],16),expected)
            self.assertEqual(subjects(finding,body),['winning-water-id'])

    def test_review_dropping_findings_or_editing_summary_cannot_ack(self):
        self.warm();at=T+12*FIVE;self.publish(self.rows(30,start=at,unique=True,first=2000),start=at)
        work=self.snapshot(at);result=evaluate(work)
        self.assertTrue(result.findings)
        with self.assertRaisesRegex(StorageError,'ANALYSIS_INPUT_RECEIPT_MISMATCH'):
            self.repo.commit_analysis(work,result.summary,[],entities=result.entities)
        altered=deepcopy(result.summary);altered['counts']['COMPLETE']=0
        with self.assertRaisesRegex(StorageError,'ANALYSIS_INPUT_RECEIPT_MISMATCH'):
            self.repo.commit_analysis(work,altered,result.findings,entities=result.entities)
        self.assertIsNotNone(self.repo.select_work(self.scope))
        self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')

    def test_real_producer_to_summary_health_and_ack_without_false_warmup_alert(self):
        self.publish(self.rows())
        result=run_one(self.repo,self.scope)
        self.assertEqual(result["status"],"ANALYSIS_COMMITTED");self.assertEqual(result["findings"],0)
        self.assertEqual(result["health"]["actor_rate"],{"INSUFFICIENT_DATA":1})
        self.assertGreater(self.db.conn.execute("SELECT count(*) AS n FROM userid.analysis_entities WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)
        self.assertEqual(run_one(self.repo,self.scope)["status"],"IDLE")

    def test_r15_model_upgrade_rebuilds_oldest_first_and_resumes_after_reconnect(self):
        old=replace(self.policy,mad_multiplier=5.)
        for index in range(3):
            self.publish(self.rows(start=T+index*FIVE,first=index*100+1),start=T+index*FIVE)
            self.assertEqual(run_one(self.repo,self.scope,old)["status"],"ANALYSIS_COMMITTED")
        self.assertIsNone(self.repo.select_work(self.scope))
        first=run_one(self.repo,self.scope,self.policy)
        self.assertEqual(first["window_start_ns"],str(T))
        self.db.close();self.db=self.open();self.repo=Repository(self.db)
        receipts=[]
        for _ in range(10):
            receipt=run_one(self.repo,self.scope,self.policy);receipts.append(receipt)
            if receipt["status"]=="IDLE":break
        self.assertEqual(receipts[-1]["status"],"IDLE")
        self.assertNotIn("REFERENCE_REBUILD_REQUIRED",[r["status"] for r in receipts])
        models=self.db.conn.execute("SELECT DISTINCT model_version FROM userid.analysis_windows WHERE source_scope=%s",(self.scope,)).fetchall()
        self.assertEqual(models,[dict(model_version=self.policy.model_version)])

    def test_r09_identical_reanalysis_keeps_finding_revision_and_operator_feedback(self):
        self.warm();at=T+12*FIVE;self.publish(self.rows(30,start=at,unique=True,first=2000),start=at)
        run_one(self.repo,self.scope)
        original=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND body->>'method'='target_diversity' AND body->'details'->>'horizon_windows'='1'",(self.scope,)).fetchone()["body"]
        self.repo.add_feedback(self.scope,original["finding_key"],original["finding_revision"],"CONFIRMED","synthetic stable review",reviewer="fixture")
        self.repo.request_reanalysis(self.scope,str(at));run_one(self.repo,self.scope)
        current=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND finding_key=%s",(self.scope,original["finding_key"])).fetchone()["body"]
        self.assertEqual(current["finding_revision"],original["finding_revision"])
        notes=self.db.conn.execute("SELECT finding_revision FROM userid.feedback WHERE source_scope=%s",(self.scope,)).fetchall()
        self.assertEqual(notes,[dict(finding_revision=original["finding_revision"])])

    def test_r10_reference_reads_are_batched_and_unrelated_publication_keeps_result(self):
        self.warm();at=T+12*FIVE
        self.publish(self.rows(start=at,first=2000),start=at)
        work=self.snapshot(at);result=evaluate(work)
        self.assertEqual(work.read_stats[4],5)
        self.publish(self.rows(start=at+FIVE,first=9000),start=at+FIVE)
        receipt=self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        stored=self.db.conn.execute("SELECT summary FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s",(self.scope,at)).fetchone()["summary"]
        self.assertEqual(stored,result.summary)
        depth=self.db.conn.execute("SELECT count(*) AS n FROM userid.windows WHERE source_scope=%s AND dirty_version>acked_version",(self.scope,)).fetchone()["n"]
        print(json.dumps(dict(stage="R10_BATCHED_REFERENCE_METRICS",reference_windows=len(work.references),
            previous_data_queries=4+len(work.references),current_data_queries=work.read_stats[4],
            lock_seconds=receipt["lock_seconds"],lock_wait_seconds=receipt["lock_wait_seconds"],pending_windows=depth,equal_result=True)))

    def test_r13_durable_success_receipt_is_created_only_after_the_result_commit(self):
        self.publish(self.rows())
        before=self.db.conn.execute("SELECT kind FROM userid.commit_observations WHERE source_scope=%s",(self.scope,)).fetchall()
        self.assertEqual(before,[dict(kind="PUBLICATION")])
        def fail(stage):
            if stage=="before_commit":raise RuntimeError("synthetic commit failure")
        with self.assertRaises(RuntimeError):run_one(self.repo,self.scope,fault=fail)
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.commit_observations WHERE source_scope=%s AND kind='ANALYSIS'",(self.scope,)).fetchone()["n"],0)
        receipt=run_one(self.repo,self.scope)
        pairs=self.db.conn.execute("SELECT kind,observed_at_ns,window_revision FROM userid.commit_observations WHERE source_scope=%s ORDER BY observed_at_ns",(self.scope,)).fetchall()
        self.assertEqual([r["kind"] for r in pairs],["PUBLICATION","ANALYSIS"])
        self.assertEqual(pairs[0]["window_revision"],pairs[1]["window_revision"])
        self.assertEqual(str(pairs[1]["observed_at_ns"]),receipt["committed_at_ns"])
        self.assertGreaterEqual(pairs[1]["observed_at_ns"],pairs[0]["observed_at_ns"])

    def test_r07_metadata_userid_survives_session_rotation_across_windows(self):
        policy=replace(self.policy,minimum_windows=3,minimum_samples=1,minimum_current=1,horizons=(2,))
        for w in range(8):
            at=T+w*FIVE;rows=[]
            for n in range(5 if w>=6 else 1):
                rid=1+w*100+n;offset=(FIVE-(5-n)*1_000_000_000) if w==6 else (n+1)*1_000_000_000
                target=str(w*5+n) if w>=6 else "ordinary"
                root=hit(rid=rid,doc=f"{rid}-root",start=at)
                inp=hit(rid=rid,doc=f"{rid}-input",start=at,message='Input:'+json.dumps(dict(Session="session-"+str(w),Parameters=dict(Identifier=target))))
                for row in (root,inp):row["_source"]["@timestamp"]=iso(at+offset)
                rows += [root,inp]
            self.publish(rows,start=at);run_one(self.repo,self.scope,policy)
        record=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND window_ns=%s AND body->>'method'='target_diversity' AND body->'details'->>'horizon_windows'='2'",(self.scope,T+7*FIVE)).fetchone()["body"]
        self.assertEqual(record["observed"],10)
        self.assertEqual(len(record["witnesses"]),10)

    def test_r17_snapshot_applies_byte_limit_during_streaming(self):
        import tracemalloc
        rows=[]
        for n in range(20):
            rows += [hit(rid=n+1,doc=f"{n}-root"),hit(rid=n+1,doc=f"{n}-input",message='Input:'+json.dumps(dict(Parameters=dict(Identifier=str(n)+"x"*5000))))]
        self.publish(rows)
        cap=32000
        limits=replace(StorageLimits(),extraction=replace(StorageLimits().extraction,total_state_bytes=cap))
        limited=Repository(self.db,limits=limits)
        tracemalloc.start()
        try:
            with self.assertRaisesRegex(StorageError,"SNAPSHOT_BYTES_BUDGET"):
                limited.snapshot(self.scope,str(T),model_version=self.policy.model_version,summary_version=SUMMARY_VERSION,include_entities=True)
            _,peak=tracemalloc.get_traced_memory()
        finally:tracemalloc.stop()
        self.assertLess(peak,2_000_000)
        print(json.dumps(dict(stage="R17_MEMORY_BOUND",budget_bytes=cap,python_peak_bytes=peak,source_requests=20)))
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_statistical_enumeration_is_reachable_through_real_extraction(self):
        self.warm();at=T+12*FIVE;self.publish(self.rows(30,start=at,unique=True,first=2000),start=at)
        result=run_one(self.repo,self.scope);self.assertGreater(result["findings"],0)
        finding=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND body->>'method'='target_diversity' AND body->'details'->>'horizon_windows'='1' AND is_current",(self.scope,)).fetchone()["body"]
        self.assertEqual(finding["observed"],30);self.assertEqual(finding["reference"]["windows"],12)
        self.assertEqual(finding["details"]["reference_mode"],"PERSONAL")

    def test_typed_numeric_long_paths_commit_and_next_window_is_analyzed(self):
        for index,length in enumerate((160,161)):
            at=T+index*FIVE
            payload={"x"*length:20,"a.b":30,"a":{"b":70}}
            self.publish([hit(rid=index+1,doc=f"root-{index}",start=at),
                hit(rid=index+1,doc=f"output-{index}",start=at,message="Output:"+json.dumps(payload))],start=at)
            receipt=run_one(self.repo,self.scope)
            self.assertEqual(receipt["status"],"ANALYSIS_COMMITTED")
            self.assertEqual(sum(receipt["health"]["response_numeric"].values()),3)
        self.assertIsNone(self.repo.select_work(self.scope))
        rows=self.db.conn.execute("SELECT start_ns,body FROM userid.analysis_entities WHERE source_scope=%s AND entity_id LIKE 'SERVICE:%%' ORDER BY start_ns",(self.scope,)).fetchall()
        self.assertEqual(len(rows),2)
        for row in rows:
            stats=row["body"]["numeric"]
            displays={v["display"]:stats[k]["sum"]/stats[k]["count"] for k,v in row["body"]["numeric_paths_v1"].items()}
            self.assertEqual(displays['$["a.b"]'],30)
            self.assertEqual(displays['$["a"]["b"]'],70)

    def test_late_identity_conflict_retracts_actor_alert_and_preserves_feedback_and_summary_pin(self):
        self.warm();at=T+12*FIVE;rows=self.rows(30,start=at,unique=True,first=2000);self.publish(rows,start=at)
        run_one(self.repo,self.scope)
        old=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND body->>'method'='target_diversity' AND body->'details'->>'horizon_windows'='1' AND is_current",(self.scope,)).fetchone()["body"]
        self.repo.add_feedback(self.scope,old["finding_key"],old["finding_revision"],"CONFIRMED","synthetic-review",reviewer="test-reviewer")
        old_history=self.db.conn.execute("SELECT body_hash FROM userid.analysis_entity_history WHERE source_scope=%s AND start_ns=%s ORDER BY entity_id",(self.scope,at)).fetchall()
        conflicts=[hit("99",rid=2000+n,doc=f"conflict-{n}",start=at,message="Input:{}") for n in range(30)]
        self.publish(rows+conflicts,start=at);run_one(self.repo,self.scope)
        self.assertFalse(self.db.conn.execute("SELECT is_current FROM userid.findings WHERE source_scope=%s AND finding_key=%s",(self.scope,old["finding_key"])).fetchone()["is_current"])
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.feedback WHERE source_scope=%s",(self.scope,)).fetchone()["n"],1)
        retained=self.db.conn.execute("SELECT body_hash FROM userid.analysis_entity_history WHERE source_scope=%s AND start_ns=%s AND summary_revision=1 ORDER BY entity_id",(self.scope,at)).fetchall()
        self.assertEqual(old_history,retained)

    def test_entity_write_fault_rolls_back_summary_shards_and_ack(self):
        self.publish(self.rows());work=self.snapshot(T);result=evaluate(work)
        def fail(stage):
            if stage=="after_entities":raise RuntimeError("synthetic-entity-fault")
        with self.assertRaisesRegex(RuntimeError,"entity-fault"):
            self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities,fault=fail)
        for table in ("analysis_windows","analysis_history","analysis_entities","analysis_entity_history"):
            self.assertEqual(self.db.conn.execute(f"SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)
        self.assertIsNotNone(self.repo.select_work(self.scope))
        self.assertEqual(run_one(self.repo,self.scope)["status"],"ANALYSIS_COMMITTED")

    def test_forged_entity_projection_and_manifest_are_rejected_without_ack(self):
        self.publish(self.rows());run_one(self.repo,self.scope)
        self.publish(self.rows(start=T+FIVE,first=100),start=T+FIVE);work=self.snapshot(T+FIVE)
        result=evaluate(work);entity=next(iter(work.references[0]["entities"].values()));entity["count"]+=999
        with self.assertRaisesRegex(StorageError,"ENTITY_SNAPSHOT_MUTATED"):
            self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        work=self.snapshot(T+FIVE);result=evaluate(work);next(iter(result.entities.values()))["count"]+=1
        with self.assertRaisesRegex(StorageError,"ENTITY_MANIFEST_MISMATCH"):
            self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_unrelated_future_publication_preserves_inflight_result(self):
        self.publish(self.rows());work=self.snapshot(T);result=evaluate(work)
        self.publish(self.rows(start=T+FIVE,first=100),start=T+FIVE)
        self.assertEqual(self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)["status"],"ANALYSIS_COMMITTED")

    def test_entity_budget_exhaustion_does_not_ack_or_truncate(self):
        self.publish(self.rows());work=self.snapshot(T);result=evaluate(work)
        limited=Repository(self.db,limits=replace(StorageLimits(),entity_rows=1))
        with self.assertRaisesRegex(StorageError,"ENTITY_ROWS_BUDGET"):
            limited.commit_analysis(work,result.summary,result.findings,entities=result.entities)
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_reference_rows_are_projected_to_current_actors_and_all_services(self):
        self.publish(self.rows()+self.rows(uid="13",first=100));run_one(self.repo,self.scope)
        self.publish(self.rows(start=T+FIVE,first=200),start=T+FIVE);work=self.snapshot(T+FIVE)
        ids=list(work.references[0]["entities"])
        self.assertEqual(sum(k.startswith("ACTOR:") for k in ids),1)
        self.assertEqual(sum(k.startswith("SERVICE:") for k in ids),1)

    def test_access_refusal_floor_needs_same_user_destination_and_minimum_span(self):
        rows=[]
        for n in range(20):
            r=hit("12",rid=100+n,doc=f"denial-{n}",path="Services.v1/InvoiceRegister",
                  message="POST https://example.test/api HTTP/1.1 (G00010 | UserAccessObjectsDoesNotContainAccessObject)")
            r["_source"]["@timestamp"]=iso(T+(n*2+1)*1_000_000_000)
            d=deepcopy(r);d["_id"]="action-"+str(n);d["_source"].update(CallPath="DBPath.pishkhan24.application.ud_prc_userSessionHasAccess",message="(SQL Parameters: @action=v1/WaterBills)")
            rows += [r,d]
        self.publish(rows);receipt=run_one(self.repo,self.scope)
        self.assertEqual(receipt["health"]["access_denied_attempts"],{"ANOMALY":1})
        self.assertEqual(receipt["health"]["actor_rate"],{"INSUFFICIENT_DATA":1})

    def test_invalid_session_uses_ip_not_missing_userid_and_does_not_require_raw_tokens(self):
        rows=[]
        for n in range(100):
            r=hit(None,rid=100+n,doc=f"invalid-{n}",path="Core.v1/LoginByOTP",message="POST https://example.test/api HTTP/1.1 (G00002 | SessionIsNotValid)")
            r["_source"].update(IP="192.0.2.1",**{"@timestamp":iso(T+(n+1)*1_000_000_000)})
            rows.append(r)
        self.publish(rows);receipt=run_one(self.repo,self.scope)
        self.assertEqual(receipt["health"]["invalid_session_attempts"],{"ANOMALY":1})
        f=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND is_current",(self.scope,)).fetchone()["body"]
        self.assertEqual(f["entity_type"],"NETWORK");self.assertIsNone(f["actor_key"])
