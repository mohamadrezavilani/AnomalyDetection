"""Synthetic two-million-row SQL probe, not operational capacity evidence.

Creates a new disposable database and minimal unlogged relations containing
only fields needed by the expiry SQL. No new indexes or server planner settings
are needed. Full-schema semantics are covered by test_expiry_lookup_pg.
"""
import json
import os
import time
import unittest
import uuid

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from userid_product.storage.repository import EXPIRY_DUE,EXPIRY_SEAL_READ,EXPIRY_REMAINING

LEGACY_DUE="""WITH due AS(SELECT r.source_scope,r.request_id FROM userid.requests r
 JOIN userid.behaviors b USING(source_scope,behavior_key) WHERE r.source_scope=%s AND r.lifecycle='OPEN'
 AND r.deadline_ns<=%s AND b.body->>'state'<>'PENDING' ORDER BY r.deadline_ns,r.request_id LIMIT %s)
 """
LEGACY_READ=LEGACY_DUE+"""SELECT r.ctid,r.tableoid FROM userid.requests r JOIN due
 ON r.source_scope=due.source_scope AND r.request_id=due.request_id"""


def scans(plan):
    result=[]
    def visit(node):
        if node.get('Relation Name') in ('requests','behaviors'):
            result.append({k:node[k] for k in ('Node Type','Relation Name','Actual Rows','Actual Loops') if k in node})
        for child in node.get('Plans',[]):visit(child)
    visit(plan)
    return result


class TwoMillionExpiryLookup(unittest.TestCase):
    def test_due_lookups_and_update_targets_do_not_scan_historical_tables(self):
        dsn=os.environ.get('P24_USERID_TEST_DSN')
        if not dsn:raise RuntimeError('P24_USERID_TEST_DSN_REQUIRED_NO_SKIP')
        provided=conninfo_to_dict(dsn)
        if not provided['dbname'].startswith('p24_userid_test_'):raise RuntimeError('ISOLATED_DATABASE_REQUIRED')
        name='p24_userid_test_scale_'+uuid.uuid4().hex[:8]
        admin=dict(provided,dbname='postgres')
        with psycopg.connect(**admin,autocommit=True) as db:
            db.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
        try:
            with psycopg.connect(**dict(provided,dbname=name),autocommit=True,row_factory=dict_row) as conn:
                conn.execute("SET statement_timeout='5min'");conn.execute("SET work_mem='16MB'");conn.execute('SET jit=off')
                conn.execute('CREATE SCHEMA userid')
                conn.execute('CREATE UNLOGGED TABLE userid.requests(source_scope text,request_id text,behavior_key text,lifecycle text,deadline_ns bigint,state json,PRIMARY KEY(source_scope,request_id),UNIQUE(source_scope,behavior_key))')
                conn.execute("CREATE INDEX userid_requests_due ON userid.requests(source_scope,deadline_ns,request_id) WHERE lifecycle='OPEN'")
                conn.execute('CREATE UNLOGGED TABLE userid.behaviors(source_scope text,behavior_key text,body json,PRIMARY KEY(source_scope,behavior_key))')
                scope='p24:synthetic:'+('s'*64)
                conn.execute("""INSERT INTO userid.requests SELECT %s,md5(n::text),md5(n::text)||md5(('b'||n)::text),
                    CASE WHEN n>1920000 THEN 'OPEN' ELSE 'SEALED' END,n,
                    CASE WHEN n>1920000 THEN '{}'::json ELSE NULL END FROM generate_series(1,2000000)n""",(scope,))
                conn.execute("""INSERT INTO userid.behaviors SELECT %s,md5(n::text)||md5(('b'||n)::text),
                    json_build_object('state',CASE WHEN n%%10=0 THEN 'PENDING' ELSE 'COMPLETE' END,
                    'payload',repeat(md5(n::text),80)) FROM generate_series(1,2000000)n""",(scope,))
                # Docker's default /dev/shm is 64 MiB. Parallel maintenance can
                # request a segment just larger than that; SQL query planning
                # retains its normal parallel settings throughout this probe.
                conn.execute('VACUUM (ANALYZE,PARALLEL 0) userid.requests')
                conn.execute('VACUUM (ANALYZE,PARALLEL 0) userid.behaviors')
                params=(scope,10**18,60000)
                before_selection=conn.execute(LEGACY_DUE+"SELECT count(*) AS n,md5(string_agg(request_id,',' ORDER BY request_id)) AS digest FROM due",params).fetchone()
                before=conn.execute('EXPLAIN (ANALYZE,FORMAT JSON) '+LEGACY_READ,params).fetchone()['QUERY PLAN'][0]
                after_selection=conn.execute(EXPIRY_DUE+"SELECT count(*) AS n,md5(string_agg(request_id,',' ORDER BY request_id)) AS digest FROM userid.requests r WHERE r.source_scope=%s AND r.ctid=ANY(ARRAY(SELECT row_tid FROM due))",params+(scope,)).fetchone()
                after=conn.execute('EXPLAIN (ANALYZE,FORMAT JSON) '+EXPIRY_SEAL_READ,params+(scope,)).fetchone()['QUERY PLAN'][0]
                remaining=conn.execute('EXPLAIN (ANALYZE,FORMAT JSON) '+EXPIRY_REMAINING,params).fetchone()['QUERY PLAN'][0]
                self.assertEqual(before_selection,after_selection)
                self.assertEqual(before_selection['n'],60000)
                old_scans=scans(before['Plan']);new_scans=scans(after['Plan'])
                self.assertTrue(any(r['Relation Name']=='behaviors' and r['Node Type']=='Seq Scan' for r in old_scans),old_scans)
                for label in (new_scans,scans(remaining['Plan'])):
                    self.assertFalse(any(r['Node Type']=='Seq Scan' for r in label),label)
                self.assertTrue(any(r['Node Type']=='Tid Scan' for r in new_scans),new_scans)
                print(json.dumps(dict(status='SYNTHETIC_EXPIRY_LOOKUP_PROBE',rows=2000000,
                    selected=60000,selection_unchanged=True,before_seconds=before['Execution Time']/1000,
                    after_seconds=after['Execution Time']/1000,remaining_seconds=remaining['Execution Time']/1000,
                    historical_table_scans_after=False,operational_capacity_proved=False)),flush=True)
        finally:
            with psycopg.connect(**admin,autocommit=True) as db:
                db.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(name)))
