"""Atomic publication with bounded expiry writes and unchanged selection."""
from unittest.mock import patch
import json
import time
import unittest
import uuid
from psycopg.errors import QueryCanceled
from userid_product.storage import repository as module
from userid_product.storage.protocol import FIVE
from .userid_web_fixtures import WebFixture
from .userid_storage_fixtures import T,batch


class BoundedExpiryWrites(WebFixture,unittest.TestCase):
    def initial(self):
        rows=self.rows(1300,start=T)
        self.publish(rows,start=T)
        for i in range(1,5):self.publish([],start=T+i*FIVE)
        return rows

    def rows_state(self):
        return self.db.conn.execute('SELECT request_id,revision,lifecycle,state_hash FROM userid.requests WHERE source_scope=%s ORDER BY request_id',(self.scope,)).fetchall()

    def test_large_expiry_uses_bounded_updates_and_never_touches_another_source(self):
        rows=self.initial();other=self.scope+':control';self.repo.create_source(other,str(T))
        certificate,extracted=batch(other,rows,start=T)
        self.repo.publish(certificate,extracted,expected_publication_epoch=0)
        execute=self.db.conn.execute;chunks=[]
        def measured(query,args=(),**kwargs):
            if query==module.EXPIRY_UPDATE:chunks.append(len(args[1]))
            return execute(query,args,**kwargs)
        with patch.object(self.db.conn,'execute',side_effect=measured):
            result=self.publish([],start=T+5*FIVE)
        self.assertEqual(chunks,[512,512,276])
        self.assertEqual(result['sealed_requests'],1300)
        self.assertTrue(all(r['lifecycle']=='SEALED' for r in self.rows_state()))
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.requests WHERE source_scope=%s AND lifecycle='OPEN'",(other,)).fetchone()['n'],1300)

    def test_error_after_first_real_update_rolls_back_the_whole_publication(self):
        self.initial();before=self.rows_state();source=self.repo.source_status(self.scope)
        execute=self.db.conn.execute;calls=[]
        def interrupted(query,args=(),**kwargs):
            result=execute(query,args,**kwargs)
            if query==module.EXPIRY_UPDATE:
                calls.append(len(args[1]));raise RuntimeError('SYNTHETIC_FAILURE_AFTER_EXPIRY_WRITE')
            return result
        with patch.object(self.db.conn,'execute',side_effect=interrupted),self.assertRaisesRegex(RuntimeError,'SYNTHETIC'):
            self.publish([],start=T+5*FIVE)
        self.assertEqual(calls,[512]);self.assertEqual(self.rows_state(),before)
        self.assertEqual(self.repo.source_status(self.scope),source)
        self.assertEqual(self.publish([],start=T+5*FIVE)['sealed_requests'],1300)


class LargeExpiryWrites(WebFixture,unittest.TestCase):
    def test_real_updates_and_nonpending_index_on_six_hundred_thousand_rows(self):
        # Full schema/constraints with generated SQL rows. Semantic extraction
        # parity, including pending and conflicting requests, is tested above
        # and by test_expiry_lookup_pg; this is a SQL scale probe.
        scopes=['p24:expiry2-scale:'+uuid.uuid4().hex+':'+x for x in ('old','new')]
        n=300000;open_rows=80000;limit=60000
        for scope in scopes:
            self.repo.create_source(scope,str(T));cert,extracted=batch(scope,[],start=T)
            self.repo.publish(cert,extracted,expected_publication_epoch=0)
            self.db.conn.execute("""INSERT INTO userid.requests SELECT %s,md5(i::text),md5(i::text)||md5(('b'||i)::text),
                CASE WHEN i>%s THEN '{}'::json ELSE NULL END,repeat('0',64),repeat('0',64),1,%s,%s,%s+i%%60,
                CASE WHEN i>%s THEN 'OPEN' ELSE 'SEALED' END FROM generate_series(1,%s) i""",
                (scope,n-open_rows,T,T,T+FIVE,n-open_rows,n))
            # Keep fixture loading statements bounded on slower CI disks while
            # retaining every foreign-key check and the full 600,000-row load.
            # Runtime/query timeout budgets are not increased for the fixture.
            for first in range(1,n+1,10000):
                self.db.conn.execute("""INSERT INTO userid.behaviors SELECT %s,md5(i::text)||md5(('b'||i)::text),
                    json_build_object('state',CASE WHEN i%%10=0 THEN 'PENDING' ELSE 'COMPLETE' END,
                    'payload',repeat(md5(i::text),40)),NULL,%s FROM generate_series(%s::integer,%s::integer) i""",
                    (scope,T,first,min(first+9999,n)))
        for table in ('requests','behaviors'):self.db.conn.execute('ANALYZE userid.'+table)
        args=(scopes[0],T+2*FIVE,limit,scopes[0])
        selected=self.db.conn.execute(module.EXPIRY_DUE+"SELECT r.request_id FROM userid.requests r WHERE r.source_scope=%s AND r.ctid=ANY(ARRAY(SELECT row_tid FROM due))",args).fetchall()
        expected=sorted(r['request_id'] for r in selected)
        started=time.monotonic()
        try:
            with self.db.conn.transaction():
                self.db.conn.execute("SET LOCAL statement_timeout='5s'")
                old=self.db.conn.execute(module.EXPIRY_SEAL,args).fetchall()
            before=dict(status='UPDATED',rows=len(old),seconds=time.monotonic()-started)
        except QueryCanceled:before=dict(status='TIMEOUT',seconds=time.monotonic()-started)
        # Docker CI has a 64 MiB shared-memory mount. Limit only the synthetic
        # fixture's maintenance worker count; query planning stays unchanged.
        self.db.conn.execute('SET max_parallel_maintenance_workers=0')
        self.db.conn.execute("CREATE INDEX IF NOT EXISTS userid_expiry_nonpending ON userid.behaviors(source_scope,behavior_key) WHERE body->>'state'<>'PENDING'")
        query_args=(scopes[1],T+2*FIVE,limit)
        plan=self.db.conn.execute('EXPLAIN (ANALYZE,FORMAT JSON) '+module.EXPIRY_SELECT,query_args).fetchone()['QUERY PLAN'][0]
        names=[]
        def visit(node):
            if node.get('Index Name'):names.append(node['Index Name'])
            for child in node.get('Plans',[]):visit(child)
        visit(plan['Plan']);self.assertIn('userid_expiry_nonpending',names)
        execute=self.db.conn.execute;chunks=[]
        def measured(query,args=(),**kwargs):
            began=time.monotonic();result=execute(query,args,**kwargs)
            if query==module.EXPIRY_UPDATE:chunks.append((len(args[1]),time.monotonic()-began))
            return result
        began=time.monotonic()
        with patch.object(self.db.conn,'execute',side_effect=measured),self.repo.transaction():
            self.repo._lock(scopes[1]);sealed,expired=self.repo._expire(scopes[1],T+2*FIVE,T+2*FIVE)
        elapsed=time.monotonic()-began
        actual=self.db.conn.execute("SELECT request_id FROM userid.requests WHERE source_scope=%s AND lifecycle='SEALED' AND deadline_ns>%s AND request_id=ANY(%s)",
            (scopes[1],T,expected)).fetchall()
        self.assertEqual(sorted(r['request_id'] for r in actual),expected)
        self.assertEqual(sealed,limit);self.assertEqual(expired,[])
        self.assertEqual(sum(r[0] for r in chunks),limit);self.assertLessEqual(max(r[0] for r in chunks),512)
        print(json.dumps(dict(synthetic_rows=2*n,before=before,after_seconds=elapsed,selected=sealed,
            write_batches=len(chunks),largest_batch=max(r[0] for r in chunks),
            slowest_write_seconds=max(r[1] for r in chunks),selector_seconds=plan['Execution Time']/1000,
            index_used=True,selection_unchanged=True,operational_capacity_proved=False)),flush=True)

