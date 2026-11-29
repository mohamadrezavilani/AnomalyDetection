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


class NativeAnalysis(unittest.TestCase):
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

    def test_real_producer_to_summary_health_and_ack_without_false_warmup_alert(self):
        self.publish(self.rows())
        result=run_one(self.repo,self.scope)
        self.assertEqual(result["status"],"ANALYSIS_COMMITTED");self.assertEqual(result["findings"],0)
        self.assertEqual(result["health"]["actor_rate"],{"INSUFFICIENT_DATA":1})
        self.assertGreater(self.db.conn.execute("SELECT count(*) AS n FROM userid.analysis_entities WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)
        self.assertEqual(run_one(self.repo,self.scope)["status"],"IDLE")

    def test_statistical_enumeration_is_reachable_through_real_extraction(self):
        self.warm();at=T+12*FIVE;self.publish(self.rows(30,start=at,unique=True,first=2000),start=at)
        result=run_one(self.repo,self.scope);self.assertGreater(result["findings"],0)
        finding=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND body->>'method'='target_diversity' AND is_current",(self.scope,)).fetchone()["body"]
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
        old=self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s AND body->>'method'='target_diversity' AND is_current",(self.scope,)).fetchone()["body"]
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

    def test_new_source_publication_rejects_inflight_result(self):
        self.publish(self.rows());work=self.snapshot(T);result=evaluate(work)
        self.publish(self.rows(start=T+FIVE,first=100),start=T+FIVE)
        with self.assertRaises(StaleFence):self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities)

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
