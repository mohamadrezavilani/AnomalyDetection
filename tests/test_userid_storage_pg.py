"""Real PostgreSQL WP02 tests. Missing explicit isolated test DSN is an error."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

from userid_product.storage import Database, Repository, StorageError, StaleFence
from userid_product.storage import database as db_module
from userid_product.storage.protocol import FIVE, StorageLimits
from .userid_storage_fixtures import T, SEEN, batch, hit, finding

MODEL = "userid-ad-storage-test-1"
SUMMARY = "userid-summary-test-1"


class PostgreSQLStorage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        value = os.environ.get("P24_USERID_TEST_DSN")
        if not value:
            raise RuntimeError("P24_USERID_TEST_DSN_REQUIRED_NO_SKIP")
        cls.config = conninfo_to_dict(value)
        if not cls.config.get("dbname","").startswith("p24_userid_test_"):
            raise RuntimeError("ISOLATED_TEST_DATABASE_REQUIRED")
        db = cls.open(bootstrap=True)
        db.migrate()
        cls.server_version = db.conn.execute("SHOW server_version").fetchone()["server_version"]
        db.close()

    @classmethod
    def open(cls, *, bootstrap=False, instance="wp02-native-test"):
        return Database(cls.config,expected_database=cls.config["dbname"],instance_id=instance,bootstrap=bootstrap)

    def setUp(self):
        self.db = self.open()
        self.repo = Repository(self.db)
        self.scope = "p24:test:"+uuid.uuid4().hex
        self.repo.create_source(self.scope,str(T))

    def tearDown(self):
        self.db.close()

    def publish(self, rows, *, start=T, repository=None, **kwargs):
        repo = repository or self.repo
        certificate,extracted = batch(self.scope,rows,start=start)
        expected = repo.source_status(self.scope)["publication_epoch"]
        return repo.publish(certificate,extracted,expected_publication_epoch=expected,**kwargs)

    def snapshot(self, start=T, repo=None, **kwargs):
        return (repo or self.repo).snapshot(self.scope,str(start),model_version=MODEL,summary_version=SUMMARY,**kwargs)

    def behavior(self, rid=1, **kwargs):
        return self.repo.get_behavior(self.scope,f"{rid:032x}",**kwargs)

    def advance(self, through):
        cursor = int(self.repo.source_status(self.scope)["next_ns"])
        while cursor < through:
            self.publish([],start=cursor)
            cursor += FIVE

    def test_migration_is_repeatable_and_instance_guard_is_fail_closed(self):
        self.assertEqual(self.db.migrate()["migrations"],[1,2,3,4,5])
        with self.assertRaisesRegex(StorageError,"INSTANCE_OR_CONTRACT"):
            self.open(instance="another-instance")

    def test_migration_checksum_drift_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            original = next(db_module.MIGRATIONS.glob("*.sql"))
            (Path(directory)/original.name).write_text(original.read_text(encoding="utf-8")+"\n-- drift\n",encoding="utf-8")
            with patch.object(db_module,"MIGRATIONS",Path(directory)):
                with self.assertRaisesRegex(StorageError,"MIGRATION_HISTORY_DRIFT"):
                    self.db.migrate()

    def test_first_publication_and_exact_int64_json_roundtrip(self):
        self.publish([hit(uid="9223372036854775807")])
        b = self.behavior()
        self.assertEqual(b["identity"]["user_id"],"9223372036854775807")
        self.assertTrue(b["occurred_at_ns"].endswith("000000001"))
        self.assertEqual(self.repo.source_status(self.scope)["next_ns"],str(T+FIVE))
        self.assertEqual(b["revision"],1)

    def test_analysis_rejects_removed_replaced_and_nested_mutated_behavior_inputs(self):
        from userid_product.storage.analysis import behavior_manifest
        self.publish([hit(),hit(rid=2,doc="second")])
        original = self.snapshot()
        replacements = [replace(original,behaviors=original.behaviors[:1]),
                        replace(original,behaviors=(original.behaviors[0],original.behaviors[0]))]
        changed = deepcopy(original.behaviors)
        changed[0]["result"]["api_code"] = "G00001"
        replacements.append(replace(original,behaviors=changed))
        replacements.append(replace(original,behaviors=changed,behavior_manifest=behavior_manifest(changed)))
        for supplied in replacements:
            with self.assertRaisesRegex(StorageError,"ANALYSIS_BEHAVIOR_SNAPSHOT_MUTATED"):
                self.repo.commit_analysis(supplied,{},[])
            self.assertIsNotNone(self.repo.select_work(self.scope))
            self.assertIsNone(self.db.conn.execute("SELECT 1 FROM userid.analysis_history WHERE source_scope=%s",(self.scope,)).fetchone())
        receipt = self.repo.commit_analysis(original,{},[])
        self.assertEqual(receipt["status"],"ANALYSIS_COMMITTED")
        history = self.db.conn.execute("SELECT body FROM userid.analysis_history WHERE source_scope=%s",(self.scope,)).fetchone()["body"]
        self.assertEqual(history["behavior_count"],2)

    def test_analysis_rejects_forged_certificate_and_semantically_invalid_result_without_ack(self):
        from contracts.userid.validate import ContractViolation, finding_key
        self.publish([hit()])
        original = self.snapshot()
        certificate = deepcopy(original.source_window);certificate["complete"]=False
        with self.assertRaisesRegex(StorageError,"ANALYSIS_SOURCE_CERTIFICATE_MUTATED"):
            self.repo.commit_analysis(replace(original,source_window=certificate),{},[])
        for field in ("key","time","coverage"):
            value = finding(original)
            if field=="key":value["finding_key"]="0"*64
            elif field=="time":
                value["window_start_ns"]=str(int(value["window_start_ns"])+1)
                value["finding_key"]=finding_key(value)
            else:value["details"]["coverage_eligible"]=value["details"]["coverage_total"]+1
            with self.assertRaises(ContractViolation):self.repo.commit_analysis(original,{},[value])
            self.assertIsNotNone(self.repo.select_work(self.scope))
        self.assertEqual(self.repo.commit_analysis(original,{},[finding(original)])["status"],"ANALYSIS_COMMITTED")

    def test_changed_capture_certificate_requeues_analysis_even_when_behavior_is_identical(self):
        root=hit();self.publish([root])
        work=self.snapshot();self.repo.commit_analysis(work,{},[])
        original=self.behavior()
        receipt=self.publish([root,hit(doc="duplicate-semantic-document")])
        self.assertEqual(receipt["changed_behaviors"],0)
        self.assertEqual(self.behavior()["revision"],original["revision"])
        self.assertIsNotNone(self.repo.select_work(self.scope))
        refreshed=self.snapshot()
        self.assertEqual(refreshed.capture_revision,2)
        self.assertEqual(refreshed.source_window["source_records"],2)
        self.assertEqual(self.repo.commit_analysis(refreshed,{},[])["status"],"ANALYSIS_COMMITTED")

    def test_identical_replay_changes_neither_cursor_epoch_nor_history(self):
        self.publish([hit()])
        before = self.repo.source_status(self.scope)
        b = self.behavior()
        certificate,e = batch(self.scope,[hit()],seen=str(int(SEEN)+10000))
        receipt = self.repo.publish(certificate,e,expected_publication_epoch=before["publication_epoch"])
        self.assertEqual(receipt["status"],"REPLAY_UNCHANGED")
        self.assertEqual(before,self.repo.source_status(self.scope))
        self.assertEqual(b,self.behavior())

    def test_gap_and_stale_publication_fence_do_not_commit(self):
        with self.assertRaisesRegex(StorageError,"CURSOR_GAP"):
            self.publish([],start=T+FIVE)
        cert,e = batch(self.scope,[hit()])
        self.repo.publish(cert,e,expected_publication_epoch=0)
        with self.assertRaises(StaleFence):
            self.repo.publish(cert,e,expected_publication_epoch=0)
        self.assertEqual(self.behavior()["revision"],1)

    def test_document_deletion_mutation_and_movement_roll_back(self):
        rows = [hit(),hit(doc="input",message="Input:{}")]
        self.publish(rows)
        before = self.repo.source_status(self.scope)
        for changed in ([rows[0]],[hit(uid="13"),rows[1]],
                        [hit(start=T+FIVE)]):
            start = T+FIVE if changed[0]["_source"]["@timestamp"] != rows[0]["_source"]["@timestamp"] else T
            with self.assertRaisesRegex(StorageError,"REMOVED_MUTATED_OR_MOVED"):
                self.publish(changed,start=start)
            self.assertEqual(before,self.repo.source_status(self.scope))

    def test_certificate_requires_exact_manifest(self):
        cert,e = batch(self.scope,[hit()])
        e.source_documents = {}
        with self.assertRaisesRegex(StorageError,"MANIFEST"):
            self.repo.publish(cert,e,expected_publication_epoch=0)
        self.assertEqual(self.repo.source_status(self.scope)["next_ns"],str(T))

    def test_late_identity_and_conflict_revise_one_behavior_and_retraction_journal(self):
        root = hit(uid=None)
        self.publish([root])
        key = self.behavior()["behavior_key"]
        valid = hit(doc="uid",message="Input:{}")
        self.publish([root,valid])
        self.assertEqual(self.behavior()["revision"],2)
        self.assertTrue(self.behavior()["features"]["actor_eligible"])
        self.publish([root,valid,hit(uid="13",doc="conflict",message="Input:{}")])
        b = self.behavior()
        self.assertEqual(b["behavior_key"],key)
        self.assertEqual(b["revision"],3)
        self.assertEqual(b["identity"]["status"],"CONFLICT")
        self.assertFalse(b["features"]["actor_eligible"])
        self.assertTrue(b["features"]["service_eligible"])
        self.assertEqual(self.behavior(revision=2)["identity"]["status"],"VALID")
        journal = self.db.conn.execute("SELECT * FROM userid.behavior_changes WHERE source_scope=%s AND revision=3",(self.scope,)).fetchone()
        self.assertTrue(journal["old_actor_eligible"])
        self.assertFalse(journal["new_actor_eligible"])

    def test_cross_window_root_moves_pending_membership_without_duplicate(self):
        self.publish([hit(path="DBPath.Helper",message="helper")])
        self.assertEqual(self.behavior()["state"],"PENDING")
        self.publish([hit(doc="completion",start=T+FIVE)],start=T+FIVE)
        self.assertEqual(self.behavior()["state"],"COMPLETE")
        self.assertEqual(len(self.snapshot().behaviors),0)
        self.assertEqual(len(self.snapshot(T+FIVE).behaviors),1)
        self.assertEqual(self.behavior()["revision"],2)

    def test_faults_roll_back_source_behaviors_dirty_and_cursor(self):
        for stage in ("after_source","after_behaviors","after_dirty","before_commit"):
            def fail(current):
                if current==stage:
                    raise RuntimeError("injected")
            with self.assertRaisesRegex(RuntimeError,"injected"):
                self.publish([hit()],fault=fail)
            self.assertEqual(self.repo.source_status(self.scope)["publication_epoch"],0)
            self.assertIsNone(self.behavior())
            self.assertIsNone(self.repo.select_work(self.scope))
        self.publish([hit()])

    def test_backend_disconnect_before_commit_rolls_back_and_reconnect_recovers(self):
        killer = self.open()
        def disconnect(stage):
            if stage=="before_commit":
                killer.conn.execute("SELECT pg_terminate_backend(%s)",(self.db.conn.info.backend_pid,))
        try:
            with self.assertRaises(psycopg.Error):
                self.publish([hit()],fault=disconnect)
        finally:
            killer.close()
        self.db.close()
        self.db = self.open()
        self.repo = Repository(self.db)
        self.assertEqual(self.repo.source_status(self.scope)["next_ns"],str(T))
        self.assertIsNone(self.behavior())
        self.publish([hit()])

    def test_two_writers_with_same_epoch_have_one_commit(self):
        cert,e = batch(self.scope,[hit()])
        def writer(_):
            db = self.open()
            try:
                Repository(db).publish(cert,e,expected_publication_epoch=0)
                return "COMMITTED"
            except StaleFence:
                return "STALE"
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(writer,range(2))),["COMMITTED","STALE"])
        self.assertEqual(self.behavior()["revision"],1)

    def test_dirty_budget_failure_preserves_publication(self):
        limited = Repository(self.db,limits=replace(StorageLimits(),dirty_windows=0))
        with self.assertRaisesRegex(StorageError,"DIRTY_WINDOW_BUDGET"):
            self.publish([hit()],repository=limited)
        self.assertEqual(self.repo.source_status(self.scope)["publication_epoch"],0)
        self.assertIsNone(self.behavior())

    def test_scope_separation(self):
        self.publish([hit()])
        self.assertIsNone(self.repo.get_behavior("other:test",f"{1:032x}"))
        self.assertIsNone(self.repo.load_request_state("other:test",f"{1:032x}"))

    def test_pending_expiry_and_completed_sealing_follow_event_watermark(self):
        self.publish([hit(),hit(rid=2,doc="pending",path="DBPath.Helper",message="helper")])
        self.assertIsNotNone(self.repo.load_request_state(self.scope,f"{1:032x}"))
        self.advance(T+6*FIVE)
        self.assertEqual(self.behavior()["state"],"COMPLETE")
        self.assertEqual(self.behavior(2)["state"],"EXPIRED")
        with self.assertRaisesRegex(StorageError,"HORIZON_CLOSED"):
            self.repo.load_request_state(self.scope,f"{1:032x}")
        rows = self.db.conn.execute("SELECT state FROM userid.requests WHERE source_scope=%s",(self.scope,)).fetchall()
        self.assertTrue(all(r["state"] is None for r in rows))
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.source_documents WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)

    def test_late_request_cannot_reopen_or_reassign_sealed_behavior(self):
        self.publish([hit()])
        original = self.behavior()
        self.advance(T+6*FIVE)
        receipt = self.publish([hit(uid="13",doc="too-late",start=T+6*FIVE)],start=T+6*FIVE)
        self.assertEqual(receipt["late_requests"],1)
        self.assertEqual(self.behavior(),original)

    def test_frozen_window_is_bounded_and_changed_evidence_is_flagged_once(self):
        root = hit()
        self.publish([root])
        self.advance(T+6*FIVE)
        before = self.repo.source_status(self.scope)
        receipt = self.publish([root,hit(uid="13",doc="late",message="Input:{}")],history=True)
        self.assertEqual(receipt["status"],"LATE_WINDOW_DISCARDED")
        self.assertEqual(receipt["next_ns"],before["next_ns"])
        after = self.repo.source_status(self.scope)
        again = self.publish([root,hit(uid="13",doc="late",message="Input:{}")],history=True)
        self.assertEqual(after,self.repo.source_status(self.scope))
        self.assertEqual(again["status"],"LATE_WINDOW_DISCARDED")
        self.assertEqual(self.publish([root])["status"],"REPLAY_UNCHANGED")

    def test_overlap_history_requires_explicit_intent_inside_mutable_horizon(self):
        root = hit()
        self.publish([root])
        self.advance(T+4*FIVE)
        rows = [root,hit(doc="extra",message="Input:{}")]
        with self.assertRaisesRegex(StorageError,"EXPLICIT_HISTORY"):
            self.publish(rows)
        self.assertEqual(self.publish(rows,history=True)["status"],"PUBLISHED")

    def test_causal_snapshot_and_atomic_summary_result_ack(self):
        self.publish([hit()])
        first = self.snapshot(reference_windows=12)
        self.assertEqual(first.references,())
        self.repo.commit_analysis(first,{"requests":1},[finding(first)])
        self.assertIsNone(self.repo.select_work(self.scope))
        self.publish([hit(rid=2,doc="next",start=T+FIVE)],start=T+FIVE)
        second = self.snapshot(T+FIVE)
        self.assertEqual(second.references[0]["status"],"AVAILABLE")
        self.assertTrue(all(int(r["start_ns"])<int(second.start_ns) for r in second.references))
        self.repo.commit_analysis(second,{"requests":1},[finding(second,status="ANOMALY")])
        self.assertIsNone(self.repo.select_work(self.scope))

    def test_source_change_rejects_analysis_and_leaves_dirty_unacked(self):
        root = hit()
        self.publish([root])
        work = self.snapshot()
        self.publish([root,hit(doc="more",message='Input:{"BillID":"fixture"}')])
        with self.assertRaises(StaleFence):
            self.repo.commit_analysis(work,{"requests":1},[finding(work)])
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_reference_epoch_and_dirty_version_are_separate_fences(self):
        self.publish([hit()])
        self.publish([hit(rid=2,doc="next",start=T+FIVE)],start=T+FIVE)
        work = self.snapshot(T+FIVE)
        self.repo.commit_analysis(self.snapshot(),{"requests":1},[])
        with self.assertRaises(StaleFence):
            self.repo.commit_analysis(work,{},[])
        fresh = self.snapshot(T+FIVE)
        self.repo.request_reanalysis(self.scope,str(T+FIVE))
        with self.assertRaises(StaleFence):
            self.repo.commit_analysis(fresh,{},[])

    def test_double_ack_is_rejected(self):
        self.publish([hit()])
        work = self.snapshot()
        self.repo.commit_analysis(work,{},[])
        with self.assertRaises(StaleFence):
            self.repo.commit_analysis(work,{},[])

    def test_analysis_faults_never_partially_save_or_ack(self):
        self.publish([hit()])
        work = self.snapshot()
        for stage in ("after_summary","after_findings","before_ack","before_commit"):
            def fail(current):
                if current==stage:
                    raise RuntimeError("injected")
            with self.assertRaisesRegex(RuntimeError,"injected"):
                self.repo.commit_analysis(work,{},[finding(work)],fault=fail)
            self.assertIsNotNone(self.repo.select_work(self.scope))
            self.assertIsNone(self.db.conn.execute("SELECT 1 FROM userid.findings WHERE source_scope=%s",(self.scope,)).fetchone())
        self.repo.commit_analysis(work,{},[finding(work)])

    def test_feedback_remains_bound_to_immutable_original_revision(self):
        self.publish([hit()])
        work = self.snapshot()
        self.repo.commit_analysis(work,{},[finding(work)])
        feedback = self.repo.add_feedback(self.scope,finding(work)["finding_key"],1,"CONFIRMED","fixture",reviewer="test-operator")
        self.repo.request_reanalysis(self.scope,str(T))
        fresh = self.snapshot()
        self.repo.commit_analysis(fresh,{},[finding(fresh,observed=2)])
        row = self.db.conn.execute("SELECT finding_revision FROM userid.feedback WHERE feedback_id=%s",(int(feedback),)).fetchone()
        self.assertEqual(row["finding_revision"],1)
        old = self.db.conn.execute("SELECT body FROM userid.finding_history WHERE source_scope=%s AND revision=1",(self.scope,)).fetchone()
        self.assertEqual(old["body"]["observed"],1)
        self.repo.request_reanalysis(self.scope,str(T))
        self.repo.commit_analysis(self.snapshot(),{},[])
        self.assertFalse(self.db.conn.execute("SELECT is_current FROM userid.findings WHERE source_scope=%s",(self.scope,)).fetchone()["is_current"])
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.feedback WHERE source_scope=%s",(self.scope,)).fetchone()["n"],1)

    def test_transitive_reference_dependencies_are_invalidated(self):
        root = hit()
        self.publish([root])
        self.repo.commit_analysis(self.snapshot(),{"requests":1},[])
        for i in (1,2):
            self.publish([hit(rid=i+1,doc=str(i),start=T+i*FIVE)],start=T+i*FIVE)
            self.repo.commit_analysis(self.snapshot(T+i*FIVE,reference_windows=1),{"requests":1},[])
        self.publish([root,hit(doc="late-data",message='Input:{"BillID":"fixture"}')],history=True)
        dirty = self.db.conn.execute("SELECT start_ns FROM userid.windows WHERE source_scope=%s AND dirty_version>acked_version ORDER BY start_ns",(self.scope,)).fetchall()
        self.assertEqual([r["start_ns"] for r in dirty],[T,T+FIVE,T+2*FIVE])

    def test_finding_fence_scope_reference_and_witness_must_match(self):
        self.publish([hit()])
        work = self.snapshot()
        for mutate in (lambda r:r.update(source_epoch=99),lambda r:r.update(source_scope="other:test"),
                       lambda r:r["witnesses"][0].update(behavior_revision=99)):
            result = finding(work)
            mutate(result)
            from contracts.userid.validate import finding_key
            result["finding_key"] = finding_key(result)
            with self.assertRaises(StorageError):
                self.repo.commit_analysis(work,{},[result])
        with self.assertRaisesRegex(StorageError,"REFERENCE_NOT_IN_CAUSAL"):
            self.repo.commit_analysis(work,{},[finding(work,status="ANOMALY")])

    def test_reference_and_result_budgets_fail_without_ack(self):
        self.publish([hit()])
        with self.assertRaisesRegex(StorageError,"REFERENCE_LOOKBACK_BUDGET"):
            self.snapshot(reference_windows=StorageLimits().reference_windows+1)
        limited = Repository(self.db,limits=replace(StorageLimits(),summary_bytes=1))
        with self.assertRaisesRegex(StorageError,"SUMMARY_BYTES_BUDGET"):
            limited.commit_analysis(self.snapshot(),{"requests":1},[])
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_initial_migration_failure_rolls_back_all_ddl(self):
        from userid_product.storage.database import create_database
        config = dict(self.config,dbname="p24_userid_test_"+uuid.uuid4().hex[:16])
        create_database(dict(self.config,dbname="postgres"),config["dbname"])
        db = Database(config,expected_database=config["dbname"],instance_id="migration-test",bootstrap=True)
        try:
            def fail(stage):
                raise RuntimeError("migration-injected")
            with self.assertRaisesRegex(RuntimeError,"migration-injected"):
                db.migrate(fault=fail)
            self.assertIsNone(db.conn.execute("SELECT to_regclass('userid.instance') AS t").fetchone()["t"])
            self.assertEqual(db.migrate()["migrations"],[1,2,3,4,5])
        finally:
            db.close()

    def test_bootstrap_refuses_existing_unrelated_database_objects(self):
        from userid_product.storage.database import create_database
        config = dict(self.config,dbname="p24_userid_test_"+uuid.uuid4().hex[:16])
        create_database(dict(self.config,dbname="postgres"),config["dbname"])
        with psycopg.connect(**config,autocommit=True) as conn:
            conn.execute("CREATE TABLE public.unrelated_application(id integer)")
        with self.assertRaisesRegex(StorageError,"EMPTY_DATABASE"):
            Database(config,expected_database=config["dbname"],instance_id="other",bootstrap=True)

    def test_concurrent_migration_is_serialized(self):
        from userid_product.storage.database import create_database
        config = dict(self.config,dbname="p24_userid_test_"+uuid.uuid4().hex[:16])
        create_database(dict(self.config,dbname="postgres"),config["dbname"])
        def migrate(_):
            db = Database(config,expected_database=config["dbname"],instance_id="parallel",bootstrap=True)
            try:
                return db.migrate()["migrations"]
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(migrate,range(2))),[[1,2,3,4,5],[1,2,3,4,5]])

    def test_evaluated_actor_finding_cannot_claim_another_user(self):
        self.publish([hit()])
        self.repo.commit_analysis(self.snapshot(),{"requests":1},[])
        self.publish([hit(rid=2,doc="next",start=T+FIVE)],start=T+FIVE)
        work = self.snapshot(T+FIVE)
        result = finding(work,status="ANOMALY")
        result.update(actor_key="d"*64,entity_key="d"*64)
        from contracts.userid.validate import finding_key
        result["finding_key"] = finding_key(result)
        with self.assertRaisesRegex(StorageError,"WITNESS_DOES_NOT_SUBSTANTIATE_SIGNAL"):
            self.repo.commit_analysis(work,{},[result])

    def test_storage_owns_its_commit_instead_of_acknowledging_an_outer_transaction(self):
        with self.db.conn.transaction():
            with self.assertRaisesRegex(StorageError,"STORAGE_MUST_OWN_TRANSACTION"):
                self.publish([hit()])
        self.assertEqual(self.repo.source_status(self.scope)["publication_epoch"],0)
        self.assertIsNone(self.behavior())

    def test_reference_snapshot_mutation_is_rejected(self):
        self.publish([hit()])
        self.repo.commit_analysis(self.snapshot(),{"requests":1},[])
        self.publish([hit(rid=2,doc="next",start=T+FIVE)],start=T+FIVE)
        work = self.snapshot(T+FIVE)
        work.references[0]["summary"]["requests"] = 999
        with self.assertRaisesRegex(StorageError,"REFERENCE_SNAPSHOT_MUTATED"):
            self.repo.commit_analysis(work,{},[])

    def test_json_roundtrip_preserves_float_types_signed_zero_and_replay_hashes(self):
        import math
        from userid_product.extraction import materialize,behavior_hash
        rows = [hit(),hit(doc="input",message='Input:{"Amount":1e20,"Balance":-0.0,"BillID":"fixture"}')]
        certificate,extracted = batch(self.scope,rows)
        expected = materialize(extracted.states[f"{1:032x}"])
        self.repo.publish(certificate,extracted,expected_publication_epoch=0)
        self.assertEqual(behavior_hash(self.behavior()),behavior_hash(expected))
        self.publish(rows+[hit(doc="copy",message=rows[1]["_source"]["message"])])
        self.assertEqual(self.behavior()["revision"],1)
        self.assertTrue(self.behavior()["features"]["input"]["eligibility"]["numeric"])
        self.repo.commit_analysis(self.snapshot(),{"large":1e20,"signed":-0.0},[])
        self.publish([hit(rid=2,doc="next",start=T+FIVE)],start=T+FIVE)
        work = self.snapshot(T+FIVE)
        self.assertIsInstance(work.references[0]["summary"]["large"],float)
        self.assertEqual(math.copysign(1.,work.references[0]["summary"]["signed"]),-1.)
        self.repo.commit_analysis(work,{},[])

    def test_pending_behavior_can_explain_insufficient_data_without_fabricating_completion(self):
        self.publish([hit(path="DBPath.Helper",message="helper")])
        work = self.snapshot()
        self.assertIsNone(work.behaviors[0]["occurred_at_ns"])
        self.repo.commit_analysis(work,{"pending":1},[finding(work)])
        row = self.db.conn.execute("SELECT body FROM userid.findings WHERE source_scope=%s",(self.scope,)).fetchone()
        self.assertEqual(row["body"]["status"],"INSUFFICIENT_DATA")


if __name__=="__main__":
    unittest.main()
