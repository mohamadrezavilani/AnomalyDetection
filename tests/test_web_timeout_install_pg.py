import io
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch
import zipfile
from tools import set_userid_web_timeout as tool
from .test_ingest_inspection_pg import PostgreSQLIngestInspection
from .userid_runtime_fixtures import configuration,CODE


class WebTimeoutInstall(PostgreSQLIngestInspection):
    def setUp(self):
        super().setUp();self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup);self.folder=Path(self.tmp.name)
        self.old=self.folder/'old';self.old.mkdir()
        ref=os.environ.get('P24_WEB15_OLD_REF','3da4822c4ad07c48b381a078cb30e32c707e0981')
        raw=subprocess.check_output(['git','-C',str(CODE),'archive','--format=zip',ref])
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(self.old)
        manifest=json.loads((self.old/'userid_product/runtime/MANIFEST.json').read_text())
        self.old_sha=hashlib.sha256(json.dumps(manifest['files_sha256'],sort_keys=True).encode()).hexdigest()
        self.assertIn(self.old_sha,tool.BASE_SHAS)
        self.cfg=configuration(self.folder/'private',self.connection,scope=self.scope,roles=['web'])
        body=json.loads(self.cfg.path.read_text());body['runtime']['code_root']=str(self.old);self.cfg.path.write_text(json.dumps(body))
        self.helper=CODE/'tools/recover_userid_ingest.py';self.controller=CODE/'tools/install_userid_web.py'
        self.loader=tool.load
        def loaded(*a):
            h,c=self.loader(*a);c.ORIGIN=str(CODE);return h,c
        self.change=patch.object(tool,'load',side_effect=loaded);self.change.start();self.addCleanup(self.change.stop)
        self.ref=subprocess.check_output(['git','rev-parse',os.environ.get('P24_WEB15_REF',tool.RELEASE)],text=True,cwd=CODE).strip()
        p=patch.object(tool,'RELEASE',self.ref);p.start();self.addCleanup(p.stop)
        _,self.c=tool.load(self.helper,self.controller);self.baseline=dict(helper=str(self.helper),controller=str(self.controller))
        self.new=self.folder/'new';self.state=self.folder/'state'
        self.c.rpc(self.old,self.cfg.path,self.old_sha,'init-web',baseline=self.baseline)
        self.c.rpc(self.old,self.cfg.path,self.old_sha,'start-web',baseline=self.baseline)
        self.addCleanup(self.stop)

    def stop(self):
        for root,config,sha in ((self.new,self.state/'private/deployment.json',tool.NEW_SHA),(self.old,self.cfg.path,self.old_sha)):
            if config.exists():
                try:self.c.rpc(root,config,sha,'stop-web',baseline=self.baseline)
                except Exception:pass

    def test_web_only_switch_and_real_reads_longer_than_fifteen_seconds(self):
        original=self.cfg.path.read_bytes();before=self.evidence()
        result=tool.install(self.helper,self.controller,apply=True,release=self.new,state=self.state,check_path='/cases?view=services&days=3&state=ALL')
        self.assertEqual(result['status'],'USERID_WEB_TIMEOUT_60000_ACTIVE',result)
        self.assertEqual(result['health']['read_budget_ms'],60000)
        self.assertEqual(result['requested_page']['http_status'],200)
        self.assertEqual(result['requested_page']['read_budget_ms'],60000)
        self.assertTrue(result['processing_pids_preserved']);self.assertEqual(original,self.cfg.path.read_bytes())
        self.assertTrue(all(v['http_status']==200 and v['read_budget_ms']==60000 for v in result['pages'].values()),result)
        code="""import json,sys,time
from userid_product.runtime.config import Settings
from userid_product.web import create_app
from userid_product.web.config import WebConfig
from psycopg.errors import QueryCanceled
cfg=Settings.load(sys.argv[1]);private=cfg.secrets();out={}
for name,budget in [('old',15000),('new',60000)]:
 app=create_app(WebConfig(cfg.runtime['database_name'],cfg.instance,cfg.scope,read_budget_ms=budget),private['database'],secret_key=private['web_secret'])
 began=time.monotonic()
 try:
  with app.extensions['userid_gateway'].session() as reader:reader.one('SELECT pg_sleep(15.2)')
  out[name]={'status':'READ_OK','seconds':time.monotonic()-began}
 except QueryCanceled:out[name]={'status':'TIMEOUT','seconds':time.monotonic()-began}
print(json.dumps(out))
"""
        run=subprocess.run([sys.executable,'-B','-c',code,result['active_web_config']],cwd=self.new,capture_output=True,text=True,timeout=45)
        self.assertEqual(run.returncode,0,run.stdout+run.stderr);timing=json.loads(run.stdout)
        self.assertEqual(timing['old']['status'],'TIMEOUT');self.assertEqual(timing['new']['status'],'READ_OK');self.assertGreater(timing['new']['seconds'],15)
        self.assertEqual(before,self.evidence())
        env=dict(os.environ,P24_OLD_CASES_REPO=str(CODE),P24_OLD_CASES_REF=os.environ.get('P24_WEB15_PRIOR_REF','5330ccc4d46ac12cbb48a71d6dfb08b4af7b52cf'))
        check=subprocess.run([sys.executable,'-B','-m','unittest','-v',
            'tests.test_userid_viewer_launch_pg.CaseInspection.test_group_query_reads_eligibility_once_on_five_thousand_relational_cases'],
            cwd=self.new,env=env,capture_output=True,text=True,timeout=90)
        self.assertEqual(check.returncode,0,check.stdout+check.stderr)
        self.assertIn('"read_equivalence": true',check.stdout)
        self.assertEqual(before,self.evidence())
        repeated=tool.install(self.helper,self.controller,apply=True,release=self.new,state=self.state)
        self.assertEqual(repeated['status'],'USERID_WEB_TIMEOUT_60000_ALREADY_ACTIVE',repeated)

    def test_failed_health_check_restores_the_original_web(self):
        original=self.cfg.path.read_bytes()
        with patch.object(tool,'http',side_effect=OSError('synthetic unavailable health')):
            result=tool.install(self.helper,self.controller,apply=True,release=self.new,state=self.state,check_path='/cases?view=services&days=3&state=ALL')
        self.assertEqual(result['status'],'USERID_WEB_TIMEOUT_NOT_COMPLETE',result)
        self.assertTrue(result['previous_web_restored'],result);self.assertEqual(original,self.cfg.path.read_bytes())
        self.assertEqual(tool.http(json.loads(original),'/healthz')['http_status'],200)
