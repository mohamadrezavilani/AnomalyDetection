"""Bound every COPY and FK write, retaining complete-window atomicity."""
import time
import unittest
import uuid
from unittest.mock import patch
from psycopg import sql
from psycopg.errors import QueryCanceled
from userid_product.storage import repository as module
from .userid_web_fixtures import WebFixture
from .userid_storage_fixtures import T


class PersistenceBatches(WebFixture,unittest.TestCase):
    def counts(self):
        return {name:self.db.conn.execute('SELECT count(*) AS n FROM userid.'+name+' WHERE source_scope=%s',(self.scope,)).fetchone()['n']
                for name in ('windows','requests','behaviors','behavior_history','behavior_changes')}

    def test_slow_change_history_copy_exceeds_one_statement_budget_but_bounded_batches_commit(self):
        rows=self.rows(1300,start=T);source=self.repo.source_status(self.scope);before=self.counts()
        name='slow_change_'+uuid.uuid4().hex;ident=sql.Identifier(name)
        self.db.conn.execute(sql.SQL("CREATE FUNCTION userid.{}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.source_scope={} THEN PERFORM pg_sleep(0.003); END IF; RETURN NEW; END $$").format(ident,sql.Literal(self.scope)))
        self.db.conn.execute(sql.SQL('CREATE TRIGGER {} BEFORE INSERT ON userid.behavior_changes FOR EACH ROW EXECUTE FUNCTION userid.{}()').format(ident,ident))
        try:
            self.db.conn.execute("SET statement_timeout='3s'")
            with patch.object(module,'PERSIST_BATCH',100000),self.assertRaises(QueryCanceled):self.publish(rows,start=T)
            self.assertEqual(self.counts(),before);self.assertEqual(self.repo.source_status(self.scope),source)
            sizes=[];real=self.repo._persist_batch
            def measured(scope,prepared):sizes.append(len(prepared));return real(scope,prepared)
            began=time.monotonic()
            with patch.object(self.repo,'_persist_batch',side_effect=measured):result=self.publish(rows,start=T)
            self.assertEqual(result['status'],'PUBLISHED');self.assertEqual(sizes,[512,512,276])
            self.assertGreater(time.monotonic()-began,3)
            self.assertEqual(self.counts(),dict(windows=1,requests=1300,behaviors=1300,behavior_history=1300,behavior_changes=1300))
            committed=self.counts();self.assertEqual(self.publish(rows,start=T)['status'],'REPLAY_UNCHANGED');self.assertEqual(self.counts(),committed)
        finally:
            self.db.conn.execute('SET statement_timeout=60000')
            self.db.conn.execute(sql.SQL('DROP TRIGGER {} ON userid.behavior_changes').format(ident))
            self.db.conn.execute(sql.SQL('DROP FUNCTION userid.{}()').format(ident))

    def test_failure_after_the_first_complete_copy_batch_rolls_back_every_table_and_cursor(self):
        source=self.repo.source_status(self.scope);before=self.counts();rows=self.rows(1300,start=T)
        real=self.repo._persist_batch;written=[]
        def interrupted(scope,prepared):
            real(scope,prepared);written.append(len(prepared));raise RuntimeError('SYNTHETIC_FAILURE_AFTER_COPY_BATCH')
        with patch.object(self.repo,'_persist_batch',side_effect=interrupted),self.assertRaisesRegex(RuntimeError,'SYNTHETIC'):
            self.publish(rows,start=T)
        self.assertEqual(written,[512]);self.assertEqual(self.counts(),before);self.assertEqual(self.repo.source_status(self.scope),source)
        self.assertEqual(self.publish(rows,start=T)['status'],'PUBLISHED');self.assertEqual(self.counts()['behavior_changes'],1300)
