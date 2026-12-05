"""Real read-only PostgreSQL plans; no collector retry and no mutation."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
import zipfile

from psycopg.errors import QueryCanceled
from psycopg.conninfo import conninfo_to_dict
from userid_product.storage import Database, Repository
from tools import inspect_userid_ingest as tool
from .userid_runtime_fixtures import configuration, CODE
from .userid_storage_fixtures import T, batch, hit


class PostgreSQLIngestInspection(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        dsn=os.environ.get('P24_USERID_TEST_DSN')
        if not dsn:raise RuntimeError('P24_USERID_TEST_DSN_REQUIRED_NO_SKIP')
        cls.connection=conninfo_to_dict(dsn)
        if not cls.connection['dbname'].startswith('p24_userid_test_'):raise RuntimeError('ISOLATED_DATABASE_REQUIRED')
        db=cls.open(bootstrap=True);db.migrate();db.close()

    @classmethod
    def open(cls,**kw):
        return Database(cls.connection,expected_database=cls.connection['dbname'],instance_id='wp02-native-test',**kw)

    def setUp(self):
        self.db=self.open();self.addCleanup(self.db.close)
        self.scope='p24:inspect:'+uuid.uuid4().hex;repo=Repository(self.db)
        repo.create_source(self.scope,str(T))
        certificate,extracted=batch(self.scope,[hit(uid='9223372036854775807')])
        repo.publish(certificate,extracted,expected_publication_epoch=0)

    def evidence(self):
        return {name:self.db.conn.execute('SELECT row_to_json(t) AS body FROM userid.'+name+' t WHERE source_scope=%s',
            (self.scope,)).fetchall() for name in ('sources','windows','requests','behaviors','source_documents','request_fragments')}

    def test_planning_writes_does_not_execute_them_and_evidence_stays_identical(self):
        before=self.evidence()
        ro=self.open(read_only=True,statement_ms=3000,lock_ms=150);self.addCleanup(ro.close)
        result=tool.inspect(ro.conn,self.scope,self.connection['dbname'])
        self.assertEqual(result['status'],'READ_ONLY_INGEST_DIAGNOSTICS')
        self.assertEqual(result['settings']['transaction_read_only'],'on')
        self.assertEqual(result['settings']['statement_timeout'],'3000')
        for key in ('seal_complete_requests','expire_pending_requests','purge_document_manifests','purge_request_fragments'):
            self.assertIn('Node Type',result['plan_'+key],result)
        self.assertEqual(result['plan_lookup_existing_requests']['sample_count'],1)
        self.assertFalse(result['plan_lookup_existing_requests']['sample_is_failed_input'])
        self.assertEqual(result['windows']['windows'],1)
        self.assertEqual(self.evidence(),before)
        public=json.dumps(result)
        self.assertNotIn(self.scope,public)
        self.assertNotIn('9223372036854775807',public)
        self.assertNotIn('request_id=',public)

    def test_writable_session_is_refused_before_any_diagnostic_reads(self):
        with self.assertRaisesRegex(ValueError,'READ_ONLY_SESSION_REQUIRED'):
            tool.inspect(self.db.conn,self.scope,self.connection['dbname'])

    def test_available_server_log_reports_actual_timeout_without_query_parameters(self):
        cancelled=self.open(read_only=True,statement_ms=50,lock_ms=20)
        pid=cancelled.conn.execute('SELECT pg_backend_pid() AS pid').fetchone()['pid']
        try:
            with self.assertRaises(QueryCanceled):
                cancelled.conn.execute("""SELECT r.*,b.body FROM userid.requests r JOIN userid.behaviors b
                    USING(source_scope,behavior_key) CROSS JOIN pg_sleep(0.2) WHERE r.source_scope=%s""",(self.scope,))
        finally:cancelled.close()
        ro=self.open(read_only=True,statement_ms=3000);self.addCleanup(ro.close)
        until=time.monotonic()+3
        while True:
            result=tool.recent_log(ro.conn,self.connection['dbname'])
            if ro.conn.execute('SHOW logging_collector').fetchone()['logging_collector']=='on':
                self.assertEqual(result['status'],'BOUNDED_LOG_READ',result)
            if result['status']!='BOUNDED_LOG_READ':
                self.assertEqual(result['status'],'CURRENT_LOG_NOT_AVAILABLE');return
            matches=[r for r in result['cancellations'] if r['backend_pid']==pid]
            if matches or time.monotonic()>=until:break
            time.sleep(.05)
        self.assertTrue(matches,result)
        self.assertEqual(matches[-1]['cause'],'STATEMENT_TIMEOUT')
        self.assertEqual(matches[-1]['operation'],'LOOKUP_EXISTING_REQUESTS')
        self.assertLessEqual(result['bytes_read'],tool.LOG_BYTES)
        self.assertNotIn(self.scope,json.dumps(result))

    def test_cli_loads_only_the_frozen_collector_and_never_opens_runtime_state(self):
        with tempfile.TemporaryDirectory(prefix='p24-ingest-inspect-') as name:
            folder=Path(name);old=folder/'frozen collector';old.mkdir()
            archived=subprocess.check_output(['git','-C',str(CODE),'archive','--format=zip','d1ddd6d4f31b5d2be193915cb79880d2f744d84a'])
            with zipfile.ZipFile(io.BytesIO(archived)) as z:z.extractall(old)
            cfg=configuration(folder/'private',self.connection,scope=self.scope,roles=['ingest','analysis','web'])
            body=json.loads(cfg.path.read_text());body['runtime']['code_root']=str(old)
            cfg.path.write_text(json.dumps(body))
            # There are no owner/checkpoint/heartbeat files to discover or modify.
            self.assertFalse(cfg.data.exists())
            before=self.evidence()
            call=subprocess.run([sys.executable,'-B',str(Path(tool.__file__).resolve()),'--config',str(cfg.path)],
                                cwd=folder,capture_output=True,text=True,timeout=40)
            self.assertEqual(call.returncode,0,call.stdout+call.stderr)
            result=json.loads(call.stdout)
            self.assertEqual(result['status'],'READ_ONLY_INGEST_DIAGNOSTICS',result)
            self.assertFalse(result['source_attempt_consumed'])
            self.assertEqual(self.evidence(),before)
            self.assertFalse(cfg.data.exists())
            self.assertNotIn(self.connection.get('password','synthetic-private'),call.stdout)
