"""Concurrent index waits and invalid-build recovery on disposable PostgreSQL."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import time
import unittest
import psycopg
from .userid_web_fixtures import WebFixture
from tools import upgrade_userid_views as tool
from userid_product.web.indexes import FILTER_INDEXES,prepare_filters


class FilterIndexRecovery(WebFixture,unittest.TestCase):
    def setUp(self):
        super().setUp()
        for name in FILTER_INDEXES:self.db.conn.execute('DROP INDEX IF EXISTS userid.'+name)
        self.publish(self.rows(3))
        self.cfg=SimpleNamespace(runtime={'database_name':self.connection['dbname']},instance='wp02-native-test',
                                 secrets=lambda:{'database':self.connection})

    def test_old_one_second_lock_failure_leaves_invalid_index_and_resume_waits_for_writer(self):
        before=self.repo.source_status(self.scope)
        keys=self.db.conn.execute('SELECT behavior_key FROM userid.behaviors WHERE source_scope=%s ORDER BY behavior_key',(self.scope,)).fetchall()
        with psycopg.connect(**self.connection,autocommit=True) as blocker,ThreadPoolExecutor(max_workers=1) as pool:
            blocker.execute('BEGIN')
            blocker.execute('UPDATE userid.behaviors SET body=body WHERE source_scope=%s AND behavior_key=%s',(self.scope,keys[0]['behavior_key']))
            old=pool.submit(prepare_filters,self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test',apply=True)
            with self.assertRaises(psycopg.errors.LockNotAvailable):old.result(5)
            name=next(iter(FILTER_INDEXES))
            invalid=tool.filter_index_catalog(self.db.conn,name,FILTER_INDEXES[name]);self.assertFalse(invalid['valid'])
            resumed=pool.submit(tool.prepare_filter_indexes,self.cfg,budget_seconds=10)
            time.sleep(1.3);self.assertFalse(resumed.done())
            # Concurrent DDL must allow another ordinary writer to continue.
            self.db.conn.execute("SET lock_timeout='500ms'")
            self.db.conn.execute('UPDATE userid.behaviors SET body=body WHERE source_scope=%s AND behavior_key=%s',(self.scope,keys[1]['behavior_key']))
            blocker.execute('COMMIT');result=resumed.result(7)
        self.assertEqual(result['indexes'][name]['operation'],'REINDEX_CONCURRENTLY')
        self.assertEqual(result['status'],'BEHAVIOR_FILTER_INDEXES_READY')
        self.assertTrue(all(tool.filter_index_catalog(self.db.conn,n,p)['valid'] for n,p in FILTER_INDEXES.items()))
        self.assertEqual(before,self.repo.source_status(self.scope))
        again=tool.prepare_filter_indexes(self.cfg)
        self.assertFalse(again['database_mutated']);self.assertTrue(all(i['operation']=='UNCHANGED' for i in again['indexes'].values()))

    def test_concurrent_build_waits_for_old_read_snapshot_and_keeps_caller_timeouts(self):
        self.db.conn.execute("SET statement_timeout='500ms'");self.db.conn.execute("SET lock_timeout='125ms'")
        with psycopg.connect(**self.connection,autocommit=True) as snapshot,ThreadPoolExecutor(max_workers=1) as pool:
            snapshot.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
            snapshot.execute('SELECT count(*) FROM userid.behaviors').fetchone()
            old=pool.submit(prepare_filters,self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test',apply=True)
            with self.assertRaises(psycopg.errors.LockNotAvailable):old.result(5)
            name=next(iter(FILTER_INDEXES))
            invalid=tool.filter_index_catalog(self.db.conn,name,FILTER_INDEXES[name])
            self.assertFalse(invalid['valid']);self.assertTrue(invalid['ready'])
            future=pool.submit(tool.prepare_filter_indexes,self.cfg,budget_seconds=10)
            until=time.monotonic()+4;phase=None
            try:
                while time.monotonic()<until:
                    row=self.db.conn.execute("SELECT phase FROM pg_stat_progress_create_index WHERE relid='userid.behaviors'::regclass LIMIT 1").fetchone()
                    phase=row['phase'] if row else None
                    if phase=='waiting for old snapshots':break
                    time.sleep(.05)
                self.assertEqual(phase,'waiting for old snapshots')
                time.sleep(1.2);self.assertFalse(future.done())
            finally:snapshot.execute('COMMIT')
            result=future.result(7)
        self.assertEqual(result['indexes'][name]['operation'],'REINDEX_CONCURRENTLY')
        self.assertEqual(result['ddl_lock_timeout_ms'],0)
        self.assertEqual(self.db.conn.execute('SHOW statement_timeout').fetchone()['statement_timeout'],'500ms')
        self.assertEqual(self.db.conn.execute('SHOW lock_timeout').fetchone()['lock_timeout'],'125ms')
        self.assertEqual(self.config.read_budget_ms,3000)

    def test_name_collision_is_preserved_and_plan_does_not_create(self):
        plan=tool.prepare_filter_indexes(self.cfg,apply=False)
        self.assertEqual(plan['status'],'BEHAVIOR_FILTER_INDEXES_PLANNED')
        self.assertIsNone(self.db.conn.execute("SELECT to_regclass('userid.userid_web_attempts') AS name").fetchone()['name'])
        self.db.conn.execute('CREATE INDEX userid_web_attempts ON userid.behaviors(source_scope)')
        oid=self.db.conn.execute("SELECT to_regclass('userid.userid_web_attempts')::oid AS oid").fetchone()['oid']
        with self.assertRaisesRegex(ValueError,'DEFINITION_MISMATCH'):tool.prepare_filter_indexes(self.cfg)
        self.assertEqual(oid,self.db.conn.execute("SELECT to_regclass('userid.userid_web_attempts')::oid AS oid").fetchone()['oid'])

    def test_statement_deadline_is_reported_without_spending_source_attempts(self):
        before=self.repo.source_status(self.scope)
        with psycopg.connect(**self.connection,autocommit=True) as blocker,ThreadPoolExecutor(max_workers=1) as pool:
            blocker.execute('BEGIN');blocker.execute('UPDATE userid.behaviors SET body=body WHERE source_scope=%s',(self.scope,))
            future=pool.submit(tool.prepare_filter_indexes,self.cfg,budget_seconds=1.2)
            try:
                with self.assertRaises(psycopg.errors.QueryCanceled) as caught:future.result(5)
                self.assertEqual(tool.public_error(caught.exception)['sqlstate'],'57014')
            finally:blocker.execute('COMMIT')
        result=tool.prepare_filter_indexes(self.cfg,budget_seconds=10)
        self.assertEqual(result['status'],'BEHAVIOR_FILTER_INDEXES_READY')
        self.assertEqual(before,self.repo.source_status(self.scope))
