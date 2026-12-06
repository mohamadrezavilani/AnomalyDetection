"""Actual frozen EXPIRY1 collector, one manual episode, no web/AD restart."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch
import uuid

from tools import recover_userid_ingest as recovery
from . import test_web_only_install_pg as fixture


class NativeRecoveryEpisode(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.controller=Path(os.environ.get('P24_RECOVERY_TEST_CONTROLLER',Path(recovery.__file__).with_name('install_userid_web.py')))
        c=recovery.load_controller(cls.controller)
        c.OLD_SHA=recovery.PACKAGE
        c.WEB_SHA=recovery.PACKAGE
        c.RELEASE=os.environ.get('P24_RECOVERY_COLLECTOR_REF','c8f1fc08e0cd251ee75a5bb62a2ff1f9e373dfb9')
        for name,value in [('tool',c),('OLD_COMMIT',os.environ.get('P24_RECOVERY_COLLECTOR_REF','c8f1fc08e0cd251ee75a5bb62a2ff1f9e373dfb9'))]:
            p=patch.object(fixture,name,value);p.start();cls.addClassCleanup(p.stop)
        cls.c=c
        fixture.NativeWebInstall.setUpClass.__func__(cls)

    setUp=fixture.NativeWebInstall.setUp
    old_command=fixture.NativeWebInstall.old_command
    inspect=fixture.NativeWebInstall.inspect
    stop_everything=fixture.NativeWebInstall.stop_everything
    cancel_ingest_publication=fixture.NativeWebInstall.cancel_ingest_publication

    def exhausted(self):
        clear,stopped,queue=self.cancel_ingest_publication()
        for attempt in (2,3):
            self.old_command("import subprocess,uuid; from userid_product.runtime.processes import command; "
                "log=(c.data/'logs/ingest.log').open('ab'); "
                "child=subprocess.Popen(command(c,'ingest',uuid.uuid4().hex),cwd=c.code,stdout=log,stderr=subprocess.STDOUT); "
                "child.wait(timeout=30); log.close()")
            self.assertFalse(self.inspect()['roles']['ingest']['running'])
            queue=self.c.read(Path(self.body['runtime']['data_root'])/'ingest.json')
            self.assertEqual(queue['jobs'][0]['attempts'],attempt)
        return clear,self.inspect(),queue

    def run_recovery(self,apply=True):
        argv=[sys.executable,'-X','utf8','-B',str(Path(recovery.__file__).resolve()),
            '--config',str(self.current),'--controller',str(self.controller),
            '--timeout-seconds','30']+(['--apply'] if apply else [])
        result=subprocess.run(argv,capture_output=True,text=True,timeout=50)
        marker=result.stdout.rfind('\n{\n')
        text=result.stdout[marker+1:] if marker>=0 else result.stdout
        return json.loads(text)

    def assert_other_roles(self,before):
        after=self.inspect()
        for role in ('analysis','web'):
            self.assertTrue(self.c.same_process(before['roles'][role],after['roles'][role]),after)
        self.assertEqual(self.c.read(self.current),self.body)
        return after

    def test_one_extra_attempt_publishes_once_keeps_canonical_ownership_and_other_roles(self):
        clear,stopped,queue=self.exhausted();clear()
        checkpoint=Path(self.body['runtime']['data_root'])/'ingest.json'
        original=checkpoint.read_bytes()
        planned=self.run_recovery(False)
        self.assertEqual(planned['status'],'INGEST_RECOVERY_PLAN',planned)
        self.assertEqual(original,checkpoint.read_bytes())
        result=self.run_recovery()
        self.assertEqual(result['status'],'INGEST_RECOVERY_PUBLISHED',result)
        self.assertTrue(result['other_worker_pids_preserved']);self.assertTrue(result['attempt_allowance_changed'])
        self.assertEqual(result['explicit_additional_attempts'],1)
        self.assertGreater(int(result['source_after']['next_ns']),int(stopped['source']['next_ns']))
        after=self.assert_other_roles(stopped)
        self.assertTrue(after['roles']['ingest']['running'])
        self.assertIn('INGEST_DIAGNOSTIC_READY',[d['status'] for d in result['diagnostics']])
        saved=self.c.read(Path(result['report']).with_name('before.local.json'))
        self.assertEqual(saved['checkpoint'],queue)
        again=self.run_recovery();self.assertEqual(again['status'],'INGEST_ALREADY_RUNNING')
        public=json.dumps(result)
        self.assertNotIn('token',public);self.assertNotIn('synthetic-install-password',public)

    def test_persistent_error_records_original_exception_and_refuses_a_second_allowance(self):
        _,stopped,queue=self.exhausted()
        result=self.run_recovery()
        self.assertEqual(result['status'],'INGEST_RECOVERY_FAILED',result)
        self.assertEqual(result['source_after']['next_ns'],stopped['source']['next_ns'])
        self.assertEqual(result['job_after']['attempts'],3)
        detail=next(d['details'] for d in result['diagnostics'] if d['status']=='INGEST_DIAGNOSTIC_EXCEPTION')
        self.assertEqual(detail['sqlstate'],'57014');self.assertEqual(detail['error_type'],'QueryCanceled')
        self.assertTrue(detail['frames'])
        checkpoint=Path(self.body['runtime']['data_root'])/'ingest.json';before=checkpoint.read_bytes()
        again=self.run_recovery()
        self.assertEqual(again['failure']['code'],'ONE_SHOT_EPISODE_ALREADY_EXISTS_NO_RESET',again)
        self.assertEqual(before,checkpoint.read_bytes())
        self.assert_other_roles(stopped)

