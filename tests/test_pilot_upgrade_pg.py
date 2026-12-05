"""Frozen accepted pilot -> pinned fixed runtime, attempt two and crash recovery."""
from copy import deepcopy
from http.server import ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid
import zipfile

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from userid_product.storage import Database
from userid_product.storage.protocol import FIVE
from .userid_runtime_fixtures import configuration,CODE
from . import test_web_only_install_pg as fixture
from tools import install_userid_web as web
from tools import upgrade_userid_pilot as tool


class PilotUpgradeNative(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        dsn=os.environ.get('P24_USERID_TEST_DSN')
        if not dsn:raise RuntimeError('P24_USERID_TEST_DSN_REQUIRED_NO_SKIP')
        cls.connection=conninfo_to_dict(dsn)
        if not cls.connection['dbname'].startswith('p24_userid_test_'):raise RuntimeError('ISOLATED_DATABASE_REQUIRED')
        db=Database(cls.connection,expected_database=cls.connection['dbname'],instance_id='wp02-native-test',bootstrap=True)
        db.migrate();db.close()
        cls.frozen=tempfile.TemporaryDirectory(prefix='p24-upgrade-frozen-');cls.addClassCleanup(cls.frozen.cleanup)
        root=Path(cls.frozen.name);cls.old_code=root/'old code';cls.old_code.mkdir()
        archive=subprocess.check_output(['git','-C',str(CODE),'archive','--format=zip',fixture.OLD_COMMIT])
        with zipfile.ZipFile(io.BytesIO(archive)) as z:z.extractall(cls.old_code)
        cls.ref=os.environ.get('P24_UPGRADE_REF',tool.RELEASE)
        cls.new_code=root/'fixed code'
        for args in (['clone','--shared','--no-checkout',CODE,cls.new_code],
                     ['-C',cls.new_code,'checkout','--detach',cls.ref],
                     ['-C',cls.new_code,'remote','set-url','origin',web.ORIGIN]):
            subprocess.run(['git',*map(str,args)],check=True,capture_output=True)

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='p24-pilot-upgrade-');self.addCleanup(self.tmp.cleanup)
        self.folder=Path(self.tmp.name)
        self.source=ThreadingHTTPServer(('127.0.0.1',0),fixture.Source)
        self.legacy=ThreadingHTTPServer(('127.0.0.1',5021),fixture.Legacy)
        for server in (self.source,self.legacy):
            threading.Thread(target=server.serve_forever,daemon=True).start()
            self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
        self.ref_patch=patch.object(tool,'RELEASE',self.ref);self.ref_patch.start();self.addCleanup(self.ref_patch.stop)
        seed=((time.time_ns()-60_000_000_000)//FIVE-100)*FIVE
        cfg=configuration(self.folder/'private',self.connection,scope='p24:upgrade:'+uuid.uuid4().hex,
            roles=['ingest','analysis','web'],start=seed,
            elastic=dict(host=f'http://127.0.0.1:{self.source.server_port}',index_pattern='synthetic-userid-*'))
        self.config=cfg.path;self.body=deepcopy(cfg.body);self.body['runtime']['code_root']=str(self.old_code)
        self.config.write_text(json.dumps(self.body));self.state=self.folder/'upgrade control'
        secret=web.read(self.body['secrets_file']);secret['web_auth']=dict(username='synthetic',password='synthetic-upgrade-password')
        web.save(self.body['secrets_file'],secret)
        self.controller=Path(web.__file__).resolve();self.c=tool.load_controller(self.controller)
        self.addCleanup(self.stop_everything)
        self.old_command("from userid_product.runtime.operations import prepare; prepare(c,apply=True); from userid_product.runtime.processes import start; start(c)")
        self.cancel_twice()
        self.before=self.status(self.old_code,tool.OLD_SHA)
        self.checkpoint=Path(self.body['runtime']['data_root'])/'ingest.json'
        self.checkpoint_before=self.checkpoint.read_bytes()

    def old_command(self,code):
        script='import sys; from userid_product.runtime.config import Settings; c=Settings.load(sys.argv[1]); '+code
        p=subprocess.run([sys.executable,'-B','-c',script,str(self.config)],cwd=self.old_code,capture_output=True,text=True,timeout=70)
        if p.returncode:raise AssertionError(p.stdout[-3000:]+p.stderr[-3000:])

    def status(self,root,sha):return tool.call(self.c,root,self.config,sha,'upgrade-status')

    def stop_everything(self):
        current=web.read(self.config)
        root=Path(current['runtime']['code_root']);sha=tool.OLD_SHA if root==self.old_code else tool.NEW_SHA
        tool.call(self.c,root,self.config,sha,'upgrade-stop')

    def cancel_twice(self):
        scope=self.body['runtime']['source_scope'];name='upgrade_cancel_'+uuid.uuid4().hex
        frontier=int(self.status(self.old_code,tool.OLD_SHA)['source']['next_ns'])
        with psycopg.connect(**self.connection,autocommit=True) as db:
            db.execute(sql.SQL("CREATE FUNCTION userid.{}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.source_scope={} AND NEW.start_ns>={} THEN RAISE SQLSTATE '57014' USING MESSAGE='synthetic cancellation'; END IF; RETURN NEW; END $$")
                       .format(sql.Identifier(name),sql.Literal(scope),sql.Literal(frontier)))
            db.execute(sql.SQL('CREATE TRIGGER {} BEFORE INSERT ON userid.windows FOR EACH ROW EXECUTE FUNCTION userid.{}()').format(sql.Identifier(name),sql.Identifier(name)))
        def clear():
            with psycopg.connect(**self.connection,autocommit=True) as db:
                db.execute(sql.SQL('DROP TRIGGER IF EXISTS {} ON userid.windows').format(sql.Identifier(name)))
                db.execute(sql.SQL('DROP FUNCTION IF EXISTS userid.{}()').format(sql.Identifier(name)))
        self.addCleanup(clear)
        until=time.monotonic()+40
        while self.status(self.old_code,tool.OLD_SHA)['roles']['ingest']['running']:
            if time.monotonic()>=until:self.fail('original ingest failed to stop')
            time.sleep(.2)
        result=web.rpc(self.old_code,self.config,tool.OLD_SHA,'resume-ingest',timeout=60)
        self.assertEqual(result['checkpoint_after']['attempts'],2,result)
        clear()

    def apply(self,**kwargs):
        return tool.upgrade(self.config,self.controller,release_root=self.new_code,state_root=self.state,
                            apply=True,observe_seconds=2,**kwargs)

    def test_upgrade_publishes_after_attempt_two_preserves_model_auth_and_evidence(self):
        result=self.apply()
        self.assertEqual(result['status'],'USERID_PILOT_UPGRADED_AND_COLLECTING',result)
        self.assertEqual(result['initial_job']['attempts'],2)
        self.assertFalse(result['source_attempts_reset'])
        self.assertFalse(result['checkpoint_rewritten_by_controller'])
        self.assertTrue(result['read_qualification']['pages_ready'])
        self.assertEqual(result['model_version'],self.before['model'])
        self.assertTrue(result['legacy_site_preserved'])
        self.assertEqual(result['ip_search']['status'],'IP_INDEX_READY')
        self.assertGreater(int(result['source_after']['next_ns']),int(self.before['source']['next_ns']))
        self.assertGreater(result['source_after']['windows'],self.before['source']['windows'])
        expected=deepcopy(self.body);expected['runtime']['code_root']=str(self.new_code)
        self.assertEqual(web.read(self.config),expected)
        self.assertNotIn('synthetic-upgrade-password',json.dumps(result))
        again=self.apply();self.assertEqual(again['status'],'USERID_PILOT_UPGRADED_AND_COLLECTING',again)
        self.assertEqual(result['roles'],again['roles'])
        restored=self.apply(rollback=True)
        self.assertEqual(restored['status'],'USERID_PREVIOUS_PILOT_RESTORED',restored)
        self.assertTrue(restored['ingest_left_paused'])
        self.assertEqual(web.read(self.config),self.body)
        old=self.status(self.old_code,tool.OLD_SHA)
        self.assertFalse(old['roles']['ingest']['running'])
        self.assertTrue(old['roles']['web']['running']);self.assertTrue(old['roles']['analysis']['running'])
        self.assertGreaterEqual(int(old['source']['next_ns']),int(result['source_after']['next_ns']))

    def test_failed_qualification_does_not_stop_roles_or_consume_attempt_three(self):
        real=tool.call
        def fail(c,root,config,sha,action,*args,**kw):
            if action=='qualify-expiry':return dict(qualified=False,read_only=True)
            return real(c,root,config,sha,action,*args,**kw)
        with patch.object(tool,'call',side_effect=fail):result=self.apply()
        self.assertEqual(result['failure']['code'],'NEW_EXPIRY_READ_QUALIFICATION_FAILED',result)
        after=self.status(self.old_code,tool.OLD_SHA)
        for r in ('web','analysis'):self.assertTrue(web.same_process(self.before['roles'][r],after['roles'][r]))
        self.assertEqual(self.checkpoint.read_bytes(),self.checkpoint_before)
        self.assertEqual(web.read(self.config),self.body)

    def test_missing_old_web_and_analysis_are_started_on_the_fixed_release(self):
        original=self.before['desired']
        tool.call(self.c,self.old_code,self.config,tool.OLD_SHA,'upgrade-stop')
        web.save(Path(self.body['runtime']['data_root'])/'desired.json',original)
        self.assertEqual(self.checkpoint.read_bytes(),self.checkpoint_before)
        result=self.apply()
        self.assertEqual(result['status'],'USERID_PILOT_UPGRADED_AND_COLLECTING',result)
        self.assertEqual(result['initial_job']['attempts'],2)
        self.assertTrue(all(result['roles'][r]['running'] for r in tool.ROLES))
        self.assertTrue(result['legacy_site_preserved'])

    def test_operator_changed_desired_roles_are_preserved_before_upgrade(self):
        desired=Path(self.body['runtime']['data_root'])/'desired.json'
        changed=dict(web.read(desired),roles=['web','analysis']);web.save(desired,changed)
        result=self.apply()
        self.assertEqual(result['failure']['code'],'PILOT_DESIRED_STATE_CHANGED',result)
        self.assertEqual(web.read(desired),changed)
        self.assertEqual(self.checkpoint.read_bytes(),self.checkpoint_before)
        self.assertEqual(web.read(self.config),self.body)

    def test_failed_new_web_restores_old_web_and_analysis_with_attempt_two_unchanged(self):
        real=tool.call
        def fail(c,root,config,sha,action,values=None,**kw):
            if action=='upgrade-start' and sha==tool.NEW_SHA and values==dict(role='web'):
                raise ValueError('SYNTHETIC_NEW_WEB_FAILURE')
            return real(c,root,config,sha,action,values,**kw)
        with patch.object(tool,'call',side_effect=fail):result=self.apply()
        self.assertEqual(result['status'],'USERID_PILOT_UPGRADE_NOT_COMPLETE',result)
        self.assertTrue(result['previous_pilot_web_restored'],result)
        self.assertEqual(self.checkpoint.read_bytes(),self.checkpoint_before)
        self.assertEqual(web.read(self.config),self.body)
        old=self.status(self.old_code,tool.OLD_SHA)
        self.assertTrue(old['roles']['web']['running']);self.assertTrue(old['roles']['analysis']['running'])

    def test_controller_death_after_config_change_resumes_owner_and_launch(self):
        script='\n'.join(['import os,sys','from tools import upgrade_userid_pilot as t','t.RELEASE=sys.argv[5]',
            'def event(phase,**values):'," if phase=='CURRENT_CONFIG_UPDATED':os._exit(73)",'t.progress=event',
            't.upgrade(sys.argv[1],sys.argv[2],release_root=sys.argv[3],state_root=sys.argv[4],apply=True,observe_seconds=0)'])
        p=subprocess.run([sys.executable,'-B','-c',script,str(self.config),str(self.controller),str(self.new_code),str(self.state),self.ref],
            cwd=CODE,capture_output=True,text=True,timeout=90)
        self.assertEqual(p.returncode,73,p.stdout+p.stderr)
        self.assertEqual(self.checkpoint.read_bytes(),self.checkpoint_before)
        result=self.apply();self.assertEqual(result['status'],'USERID_PILOT_UPGRADED_AND_COLLECTING',result)
        self.assertEqual(result['initial_job']['attempts'],2)
