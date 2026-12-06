"""Frozen EXPIRY1 -> isolated fixed ingest, with the original web/AD alive."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
import uuid
from unittest.mock import patch
from tools import upgrade_userid_ingest as upgrade
from tools import recover_userid_ingest as recovery
from . import test_web_only_install_pg as fixture


class NativeIngestUpgrade(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.helper=Path(recovery.__file__).resolve();cls.controller=cls.helper.with_name('install_userid_web.py')
        _,c=upgrade.load(cls.helper,cls.controller)
        # Fixture package checks use its standard controller RPC, not the
        # separate ingest upgrade command under test.
        c.SCRIPT=cls.controller;c.OLD_SHA=upgrade.OLD_SHA;c.WEB_SHA=upgrade.NEW_SHA
        ref=os.environ.get('P24_EXPIRY2_REF',upgrade.RELEASE)
        cls.ref=subprocess.check_output(['git','rev-parse',ref],text=True).strip();c.RELEASE=cls.ref
        for key,value in [('tool',c),('OLD_COMMIT',os.environ.get('P24_EXPIRY1_REF','c8f1fc08e0cd251ee75a5bb62a2ff1f9e373dfb9'))]:
            p=patch.object(fixture,key,value);p.start();cls.addClassCleanup(p.stop)
        cls.c=c;fixture.NativeWebInstall.setUpClass.__func__(cls)

    setUp=fixture.NativeWebInstall.setUp
    old_command=fixture.NativeWebInstall.old_command
    inspect=fixture.NativeWebInstall.inspect
    cancel_ingest_publication=fixture.NativeWebInstall.cancel_ingest_publication

    def stop_everything(self):
        config=self.state/'deployment.json'
        if (self.state/'data/owner.json').exists():
            self.private_control('stop')
            until=time.monotonic()+15
            while time.monotonic()<until:
                if not self.private_control('status')['role']['running']:break
                time.sleep(.2)
        fixture.NativeWebInstall.stop_everything(self)

    def private_control(self,action):
        envelope=dict(root=str(self.new_code),config=str(self.state/'deployment.json'),sha=upgrade.NEW_SHA,
            action=action,baseline=dict(helper=str(self.helper),controller=str(self.controller)))
        result=subprocess.run([sys.executable,'-X','utf8','-B',str(Path(upgrade.__file__).resolve()),'_control'],
            input=json.dumps(envelope),capture_output=True,text=True,timeout=30)
        value=json.loads(result.stdout)
        self.assertNotEqual(value.get('status'),'CONTROL_FAILED',value)
        return value

    def exhausted(self,*,clear_failure=True):
        clear,stopped,_=self.cancel_ingest_publication()
        for attempt in (2,3):
            self.old_command("import subprocess,uuid; from userid_product.runtime.processes import command; "
                "log=(c.data/'logs/ingest.log').open('ab'); "
                "child=subprocess.Popen(command(c,'ingest',uuid.uuid4().hex),cwd=c.code,stdout=log,stderr=subprocess.STDOUT); "
                "child.wait(timeout=30); log.close()")
        if clear_failure:clear()
        self.old_checkpoint=Path(self.body['runtime']['data_root'])/'ingest.json'
        self.old_bytes=self.old_checkpoint.read_bytes()
        self.assertEqual(self.c.read(self.old_checkpoint)['jobs'][0]['attempts'],3)
        return self.inspect()

    def run_upgrade(self,apply=True):
        code="import sys; from tools import upgrade_userid_ingest as u; u.RELEASE=sys.argv[1]; raise SystemExit(u.main(sys.argv[2:]))"
        args=[sys.executable,'-X','utf8','-B','-c',code,self.ref,'--config',str(self.current),
            '--helper',str(self.helper),'--controller',str(self.controller),'--release-root',str(self.new_code),
            '--state-root',str(self.state),'--timeout-seconds','30']+(['--apply'] if apply else [])
        result=subprocess.run(args,cwd=Path(upgrade.__file__).resolve().parents[1],capture_output=True,text=True,timeout=90)
        at=result.stdout.rfind('\n{\n');text=result.stdout[at+1:] if at>=0 else result.stdout
        return json.loads(text)

    def test_isolated_ingest_publishes_preserves_original_checkpoint_and_worker_identities(self):
        before=self.exhausted()
        plan=self.run_upgrade(False);self.assertEqual(plan['status'],'EXPIRY2_INGEST_UPGRADE_PLAN',plan)
        result=self.run_upgrade();self.assertEqual(result['status'],'EXPIRY2_INGEST_COLLECTING',result)
        self.assertTrue(result['other_worker_pids_preserved'])
        self.assertEqual(result['index']['status'],'READY')
        self.assertLess(result['selector']['seconds'],15)
        self.assertGreater(int(result['source_after']['next_ns']),int(before['source']['next_ns']))
        after=self.inspect()
        for role in ('analysis','web'):self.assertTrue(self.c.same_process(before['roles'][role],after['roles'][role]))
        self.assertEqual(self.old_checkpoint.read_bytes(),self.old_bytes)
        self.assertEqual(self.c.read(self.current),self.body)
        new=self.c.read(self.state/'deployment.json')
        self.assertEqual(new['runtime']['enabled_roles'],['ingest'])
        self.assertEqual(new['secrets_file'],self.body['secrets_file'])
        self.assertEqual(self.run_upgrade()['status'],'EXPIRY2_INGEST_ALREADY_RUNNING')
        self.assertFalse(self.private_control('index')['changed'])
        self.assertNotIn('synthetic-install-password',json.dumps(result));self.assertNotIn('token',json.dumps(result))

    def test_index_name_collision_does_not_restart_or_change_original_workers(self):
        before=self.exhausted()
        import psycopg
        displaced=None
        with psycopg.connect(**self.connection,autocommit=True) as db:
            if db.execute("SELECT to_regclass('userid.' || %s)",(upgrade.INDEX,)).fetchone()[0]:
                displaced='expiry_fixture_'+uuid.uuid4().hex[:8]
                db.execute('ALTER INDEX userid.'+upgrade.INDEX+' RENAME TO '+displaced)
            db.execute('CREATE INDEX '+upgrade.INDEX+' ON userid.requests(source_scope,request_id)')
        def cleanup():
            with psycopg.connect(**self.connection,autocommit=True) as db:
                db.execute('DROP INDEX IF EXISTS userid.'+upgrade.INDEX)
                if displaced:db.execute('ALTER INDEX userid.'+displaced+' RENAME TO '+upgrade.INDEX)
        self.addCleanup(cleanup)
        result=self.run_upgrade()
        self.assertEqual(result['status'],'EXPIRY2_INGEST_UPGRADE_NOT_COMPLETE',result)
        self.assertEqual(result['failure']['code'],'EXPIRY_INDEX_DEFINITION_MISMATCH',result)
        after=self.inspect()
        for role in ('analysis','web'):self.assertTrue(self.c.same_process(before['roles'][role],after['roles'][role]))
        self.assertEqual(self.old_checkpoint.read_bytes(),self.old_bytes)
        self.assertFalse((self.state/'data/owner.json').exists())

    def test_fixed_source_failure_is_bounded_and_does_not_grant_another_attempt(self):
        before=self.exhausted(clear_failure=False)
        result=self.run_upgrade()
        self.assertEqual(result['status'],'EXPIRY2_INGEST_STOPPED',result)
        self.assertEqual(result['failure']['code'],'POSTGRESQL_57014',result)
        self.assertTrue(result['failure_record_matches_attempt'])
        self.assertEqual(result['source_after']['next_ns'],before['source']['next_ns'])
        self.assertEqual(result['job_after']['attempts'],3)
        checkpoint=self.state/'data/ingest.json';original=checkpoint.read_bytes()
        again=self.run_upgrade()
        self.assertEqual(again['failure']['code'],'FIXED_INGEST_ALREADY_ATTEMPTED_SEND_REPORT',again)
        self.assertEqual(checkpoint.read_bytes(),original)
        self.assertEqual(self.old_checkpoint.read_bytes(),self.old_bytes)
        after=self.inspect()
        for role in ('analysis','web'):self.assertTrue(self.c.same_process(before['roles'][role],after['roles'][role]))

