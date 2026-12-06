import json
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile
from tools import inspect_userid_live as tool
from .test_ingest_inspection_pg import PostgreSQLIngestInspection
from .userid_runtime_fixtures import configuration,CODE


class LivePostgreSQLInspection(PostgreSQLIngestInspection):
    def test_live_samples_leave_the_evidence_identical_and_redact_queries(self):
        before=self.evidence()
        other=self.open();self.addCleanup(other.close)
        ro=self.open(read_only=True,statement_ms=3000);self.addCleanup(ro.close)
        with other.conn.transaction():
            other.conn.execute('SELECT %s AS private_value',('private-query-sentinel',))
            pid=other.conn.info.backend_pid
            result=tool.inspect(ro.conn,self.scope,reader=lambda:(dict(running=False,pid=None),set()),samples=2,interval=0)
        self.assertEqual(len(result['samples']),2)
        self.assertEqual(result['samples'][0]['windows'],dict(windows=1,pending=1))
        self.assertTrue(any(r['pid']==pid for r in result['samples'][0]['activity']))
        self.assertFalse(result['database_mutated']);self.assertFalse(result['source_attempt_consumed'])
        self.assertFalse(result['live_control_files_opened'])
        self.assertEqual(self.evidence(),before)
        self.assertNotIn('private-query-sentinel',json.dumps(result))
        self.assertNotIn(self.scope,json.dumps(result))

    def test_live_writable_session_is_refused(self):
        with self.assertRaisesRegex(ValueError,'READ_ONLY_SESSION_REQUIRED'):
            tool.inspect(self.db.conn,self.scope,reader=lambda:({},set()),samples=1)

    def test_cli_samples_the_frozen_expiry2_runtime_without_creating_control_files(self):
        with tempfile.TemporaryDirectory() as name:
            folder=Path(name);root=folder/'frozen';root.mkdir()
            ref=os.environ.get('P24_EXPIRY2_REF','c0352ae299667bcdc1094dfca859aee121471ff4')
            raw=subprocess.check_output(['git','-C',str(CODE),'archive','--format=zip',ref])
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(root)
            cfg=configuration(folder/'private',self.connection,scope=self.scope,roles=['ingest'])
            body=json.loads(cfg.path.read_text());body['runtime']['code_root']=str(root);cfg.path.write_text(json.dumps(body))
            before=self.evidence();self.assertFalse(cfg.data.exists())
            call=subprocess.run([sys.executable,'-B',str(Path(tool.__file__).resolve()),'--config',str(cfg.path)],
                capture_output=True,text=True,cwd=folder,timeout=40)
            self.assertEqual(call.returncode,0,call.stdout+call.stderr)
            result=json.loads(call.stdout);self.assertEqual(len(result['samples']),3)
            self.assertFalse(result['samples'][0]['process']['running'])
            self.assertFalse(cfg.data.exists());self.assertEqual(before,self.evidence())
            self.assertNotIn(self.scope,call.stdout)
