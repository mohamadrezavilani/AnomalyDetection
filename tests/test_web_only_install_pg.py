"""Frozen old/new packages, continuing collectors, web switch and undo.

DSN and frozen git objects are mandatory. No production config is discovered.
P24_INSTALL_WEB_REF permits a local copy with exactly the same runtime bytes;
CI always uses the actual accepted UI merge commit.
"""
from copy import deepcopy
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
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
from .test_userid_runtime_pg import FakeElastic
from tools import install_userid_web as tool

OLD_COMMIT='d1ddd6d4f31b5d2be193915cb79880d2f744d84a'


class Source(FakeElastic):
    def answer(self,data):
        time.sleep(.04)
        return super().answer(data)


class Legacy(BaseHTTPRequestHandler):
    def log_message(self,*_):pass
    def do_GET(self):
        body=json.dumps(dict(status='ok',build='COMPACT-PRODUCT-20261125-38',service='compact_product')).encode()
        self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)


class NativeWebInstall(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        dsn=os.environ.get('P24_USERID_TEST_DSN')
        if not dsn:raise RuntimeError('P24_USERID_TEST_DSN_REQUIRED_NO_SKIP')
        cls.connection=conninfo_to_dict(dsn)
        if not cls.connection['dbname'].startswith('p24_userid_test_'):raise RuntimeError('ISOLATED_DATABASE_REQUIRED')
        db=Database(cls.connection,expected_database=cls.connection['dbname'],instance_id='wp02-native-test',bootstrap=True)
        db.migrate();db.close()
        cls.frozen=tempfile.TemporaryDirectory(prefix='p24-web-install-frozen-')
        cls.addClassCleanup(cls.frozen.cleanup)
        root=Path(cls.frozen.name);cls.old_code=root/'old code';cls.old_code.mkdir()
        archived=subprocess.check_output(['git','-C',str(CODE),'archive','--format=zip',OLD_COMMIT])
        with zipfile.ZipFile(io.BytesIO(archived)) as z:z.extractall(cls.old_code)
        cls.web_ref=os.environ.get('P24_INSTALL_WEB_REF',tool.RELEASE)
        cls.new_code=root/'new code'
        def git(*args):subprocess.run(['git',*map(str,args)],check=True,capture_output=True)
        git('clone','--shared','--no-checkout',CODE,cls.new_code)
        git('-C',cls.new_code,'checkout','--detach',cls.web_ref)
        git('-C',cls.new_code,'remote','set-url','origin',tool.ORIGIN)
        assert tool.rpc(cls.old_code,None,tool.OLD_SHA,'package')['package']['source_sha256']==tool.OLD_SHA
        assert tool.rpc(cls.new_code,None,tool.WEB_SHA,'package')['package']['source_sha256']==tool.WEB_SHA

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='p24-web-only-install-');self.addCleanup(self.tmp.cleanup)
        self.folder=Path(self.tmp.name)
        self.source=ThreadingHTTPServer(('127.0.0.1',0),Source)
        self.legacy=ThreadingHTTPServer(('127.0.0.1',5021),Legacy)
        for server in (self.source,self.legacy):
            threading.Thread(target=server.serve_forever,daemon=True).start()
            self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
        self.release_patch=patch.object(tool,'RELEASE',self.web_ref);self.release_patch.start();self.addCleanup(self.release_patch.stop)
        seed=((time.time_ns()-60_000_000_000)//FIVE-100)*FIVE
        cfg=configuration(self.folder/'collector',self.connection,scope='p24:install:'+uuid.uuid4().hex,
                          roles=['ingest','analysis','web'],start=seed,
                          elastic=dict(host=f'http://127.0.0.1:{self.source.server_port}',index_pattern='synthetic-userid-*'))
        self.current=cfg.path
        body=deepcopy(cfg.body);body['runtime']['code_root']=str(self.old_code)
        self.current.write_text(json.dumps(body))
        secret=tool.read(body['secrets_file']);secret['web_auth']=dict(username='synthetic',password='synthetic-install-password')
        tool.save(body['secrets_file'],secret)
        self.body=body;self.state=self.folder/'new web control'
        self.new_config=self.state/'private/deployment.json'
        self.addCleanup(self.stop_everything)
        self.old_command("from userid_product.runtime.operations import prepare; prepare(c,apply=True); from userid_product.runtime.processes import start; start(c)")
        self.before=self.inspect()

    def old_command(self,code):
        script="import sys; from userid_product.runtime.config import Settings; c=Settings.load(sys.argv[1]); "+code
        r=subprocess.run([sys.executable,'-B','-c',script,str(self.current)],cwd=self.old_code,
                         capture_output=True,text=True,timeout=70)
        if r.returncode:raise AssertionError(r.stderr[-3000:]+r.stdout[-3000:])

    def inspect(self):return tool.rpc(self.old_code,self.current,tool.OLD_SHA,'inspect')

    def stop_everything(self):
        if self.new_config.exists():
            try:tool.rpc(self.new_code,self.new_config,tool.WEB_SHA,'stop-web')
            except Exception:pass
        self.old_command("from userid_product.runtime.processes import stop; stop(c,timeout=25)")

    def install(self,**kwargs):
        return tool.install(self.current,release=self.new_code,state=self.state,apply=True,observe_seconds=2,**kwargs)

    def preserved(self):
        after=self.inspect();tool.require_processing(self.before['roles'],after['roles'])
        self.assertEqual(tool.read(self.current),self.body)
        self.assertGreaterEqual(int(after['source']['next_ns']),int(self.before['source']['next_ns']))
        return after

    def cancel_ingest_publication(self):
        """Cancel a real frozen worker transaction, never edit its checkpoint."""
        name='install_cancel_'+uuid.uuid4().hex
        scope=self.body['runtime']['source_scope']
        frontier=int(self.inspect()['source']['next_ns'])
        with psycopg.connect(**self.connection,autocommit=True) as db:
            db.execute(sql.SQL("""CREATE FUNCTION userid.{}() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF NEW.source_scope = {} AND NEW.start_ns >= {} THEN
                    RAISE SQLSTATE '57014' USING MESSAGE = 'synthetic publication cancellation';
                  END IF;
                  RETURN NEW;
                END $$""").format(sql.Identifier(name),sql.Literal(scope),sql.Literal(frontier)))
            db.execute(sql.SQL('CREATE TRIGGER {} BEFORE INSERT ON userid.windows FOR EACH ROW EXECUTE FUNCTION userid.{}()')
                       .format(sql.Identifier(name),sql.Identifier(name)))
        def clear():
            with psycopg.connect(**self.connection,autocommit=True) as db:
                db.execute(sql.SQL('DROP TRIGGER IF EXISTS {} ON userid.windows').format(sql.Identifier(name)))
                db.execute(sql.SQL('DROP FUNCTION IF EXISTS userid.{}()').format(sql.Identifier(name)))
        self.addCleanup(clear)
        until=time.monotonic()+45
        while time.monotonic()<until:
            observed=self.inspect()
            if not observed['roles']['ingest']['running']:break
            time.sleep(.2)
        else:self.fail('frozen ingest did not stop after the actual SQL cancellation')
        record=tool.read(Path(self.body['runtime']['data_root'])/'state/ingest.json')
        queue=tool.read(Path(self.body['runtime']['data_root'])/'ingest.json')
        self.assertEqual(record['state'],'BLOCKED',record)
        self.assertEqual(record['failure'],'POSTGRESQL_57014',record)
        self.assertEqual(queue['jobs'][0]['attempts'],1)
        self.assertTrue(queue['jobs'][0]['fresh'])
        self.assertEqual(queue['jobs'][0]['start_ns'],observed['source']['next_ns'])
        for role in ('analysis','web'):
            self.assertTrue(tool.same_process(self.before['roles'][role],observed['roles'][role]))
        return clear,observed,queue

    def test_known_sql_cancellation_resumes_only_ingest_then_switches_web(self):
        clear,stopped,queue=self.cancel_ingest_publication()
        clear()
        # A normal install must not silently restart collection.
        blocked=self.install()
        self.assertEqual(blocked['failure']['code'],'COLLECTOR_CHANGED_OR_NOT_HEALTHY',blocked)
        self.assertFalse(blocked['web_switch_attempted'])
        result=self.install(resume_receiver=True)
        self.assertEqual(result['status'],'USERID_FAMILIAR_WEB_ONLINE',result)
        recovery=result['ingest_recovery']
        self.assertEqual(recovery['status'],'INGEST_RESUMED_AND_PUBLISHED',recovery)
        self.assertFalse(recovery['attempt_budget_reset'])
        self.assertFalse(recovery['checkpoint_rewritten_by_controller'])
        self.assertEqual(recovery['checkpoint_before'],queue['jobs'][0])
        self.assertGreater(int(recovery['source_after']['next_ns']),int(stopped['source']['next_ns']))
        self.assertNotEqual(result['processing']['ingest']['pid'],self.before['roles']['ingest']['pid'])
        self.assertEqual(result['processing']['analysis']['pid'],self.before['roles']['analysis']['pid'])
        self.assertEqual(tool.read(self.current),self.body)
        backups=list((self.current.parent/'ingest-recovery').glob('*/before.local.json'))
        self.assertEqual(len(backups),1)
        self.assertEqual(tool.read(backups[0])['checkpoint'],queue)
        after=self.inspect()
        self.assertTrue(after['roles']['ingest']['running'])
        self.assertFalse(after['roles']['web']['running'])
        self.assertNotIn('synthetic-install-password',json.dumps(result))
        self.assertNotIn('token',json.dumps(result))

    def test_repeated_sql_cancellation_keeps_attempts_and_never_switches_web(self):
        _,stopped,queue=self.cancel_ingest_publication()
        for attempts in (2,3):
            result=self.install(resume_receiver=True)
            self.assertEqual(result['status'],'USERID_WEB_INSTALL_NOT_COMPLETE',result)
            self.assertFalse(result['web_switch_attempted'])
            self.assertEqual(result['failure']['code'],'POSTGRESQL_57014',result)
            recovery=result['ingest_recovery']
            self.assertEqual(recovery['status'],'INGEST_RECOVERY_STOPPED')
            self.assertFalse(recovery['attempt_budget_reset'])
            self.assertEqual(recovery['checkpoint_after'],dict(queue['jobs'][0],attempts=attempts))
            observed=self.inspect()
            self.assertEqual(observed['source']['next_ns'],stopped['source']['next_ns'])
            self.assertFalse(observed['roles']['ingest']['running'])
            for role in ('analysis','web'):
                self.assertTrue(tool.same_process(self.before['roles'][role],observed['roles'][role]))
        exhausted=self.install(resume_receiver=True)
        self.assertEqual(exhausted['failure']['code'],'SOURCE_ATTEMPT_BUDGET_NOT_RESET',exhausted)
        self.assertFalse(exhausted['web_switch_attempted'])
        self.assertEqual(tool.read(Path(self.body['runtime']['data_root'])/'ingest.json')['jobs'][0]['attempts'],3)
        self.assertEqual(tool.read(self.current),self.body)

    def test_switch_is_persistent_idempotent_and_manual_undo_preserves_collection(self):
        plan=tool.install(self.current,release=self.new_code,state=self.state)
        self.assertEqual(plan['status'],'USERID_WEB_INSTALL_PLAN');self.assertFalse(self.state.exists())
        result=self.install();self.assertEqual(result['status'],'USERID_FAMILIAR_WEB_ONLINE',result)
        self.assertTrue(result['processing_pids_preserved']);self.assertTrue(result['source_advanced'])
        self.assertFalse(result['auto_stop_at_deadline']);self.assertEqual(result['old_site']['status'],'ok')
        self.assertNotIn('synthetic-install-password',json.dumps(result))
        after=self.preserved();self.assertFalse(after['roles']['web']['running'])
        self.assertEqual(after['desired']['roles'],['ingest','analysis'])
        pid=result['web_pid'];again=self.install()
        self.assertEqual(again['status'],'USERID_FAMILIAR_WEB_ONLINE',again);self.assertEqual(again['web_pid'],pid)
        undone=self.install(rollback=True);self.assertEqual(undone['status'],'USERID_PREVIOUS_WEB_RESTORED',undone)
        self.assertTrue(self.preserved()['roles']['web']['running'])
        repeated=self.install();self.assertEqual(repeated['status'],'USERID_FAMILIAR_WEB_ONLINE',repeated)
        self.preserved()

    def test_failed_page_warmup_automatically_restores_old_web_without_stopping_collectors(self):
        real=tool.verify_pages
        def failure(config,*,familiar):
            if familiar:raise ValueError('SYNTHETIC_WEB_WARMUP_FAILURE')
            return real(config,familiar=False)
        with patch.object(tool,'verify_pages',side_effect=failure):result=self.install()
        self.assertEqual(result['status'],'USERID_WEB_INSTALL_NOT_COMPLETE',result)
        self.assertTrue(result['old_userid_web_restored'],result)
        self.assertTrue(self.preserved()['roles']['web']['running'])
        self.assertEqual(self.install()['status'],'USERID_FAMILIAR_WEB_ONLINE')

    def test_controller_death_after_old_web_stop_is_resumable(self):
        script="\n".join([
            'import os,sys',
            'from tools import install_userid_web as t',
            't.RELEASE=sys.argv[4]',
            'def event(phase,**values):',
            " if phase=='OLD_WEB_STOPPED':os._exit(73)",
            't.progress=event',
            't.install(sys.argv[1],release=sys.argv[2],state=sys.argv[3],apply=True,observe_seconds=0)'])
        r=subprocess.run([sys.executable,'-B','-c',script,str(self.current),str(self.new_code),str(self.state),self.web_ref],
                         cwd=CODE,capture_output=True,text=True,timeout=90)
        self.assertEqual(r.returncode,73,r.stdout+r.stderr)
        self.assertEqual(tool.read(self.state/'private/Web_Switch.local.json')['phase'],'OLD_WEB_STOPPED')
        self.assertFalse(self.preserved()['roles']['web']['running'])
        result=self.install();self.assertEqual(result['status'],'USERID_FAMILIAR_WEB_ONLINE',result)
        self.preserved()

    def test_staging_failure_keeps_the_existing_web_and_collectors(self):
        with patch.object(tool,'stage',side_effect=ValueError('SYNTHETIC_GIT_PIN_FAILURE')):result=self.install()
        self.assertEqual(result['status'],'USERID_WEB_INSTALL_NOT_COMPLETE')
        after=self.preserved();self.assertTrue(after['roles']['web']['running'])
        self.assertEqual(after['roles']['web']['pid'],self.before['roles']['web']['pid'])
