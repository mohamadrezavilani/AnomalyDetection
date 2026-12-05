"""Actual accepted collector and new frozen web, switch/undo and progress.

Optional local refs must have exactly the pinned runtime bytes. CI uses actual
release commits and checks both process ownership and source advancement.
"""
import os
from pathlib import Path
import time
import unittest
from unittest.mock import patch
from tools import upgrade_userid_views as tool
from . import test_web_only_install_pg as fixture


class NativeViewsUpgrade(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        collector=os.environ.get('P24_VIEWS_COLLECTOR_REF','c8f1fc08e0cd251ee75a5bb62a2ff1f9e373dfb9')
        web=os.environ.get('P24_VIEWS_WEB_REF',tool.RELEASE)
        change=patch.object(tool,'RELEASE',web);change.start();cls.addClassCleanup(change.stop)
        c,_=tool.load_controller(Path(tool.__file__).with_name('install_userid_viewer.py'));c.OLD_SHA=tool.ACCEPTED[1]
        for name,value in [('tool',c),('OLD_COMMIT',collector)]:
            p=patch.object(fixture,name,value);p.start();cls.addClassCleanup(p.stop)
        from .userid_runtime_fixtures import change
        configure=fixture.configuration
        def lan_configuration(*args,**kw):return change(configure(*args,**kw),bind_host='0.0.0.0')
        p=patch.object(fixture,'configuration',side_effect=lan_configuration);p.start();cls.addClassCleanup(p.stop)
        cls.c=c
        fixture.NativeWebInstall.setUpClass.__func__(cls)

    setUp=fixture.NativeWebInstall.setUp
    old_command=fixture.NativeWebInstall.old_command
    inspect=fixture.NativeWebInstall.inspect
    stop_everything=fixture.NativeWebInstall.stop_everything
    preserved=fixture.NativeWebInstall.preserved

    def install(self,**kwargs):
        return tool.install(self.current,controller=Path(tool.__file__).with_name('install_userid_viewer.py'),
                            release=self.new_code,state=self.state,apply=True,observe_seconds=2,**kwargs)

    def test_switch_and_rollback_preserve_collectors_checkpoint_and_analysis_progress(self):
        before=self.inspect()
        source_secret=Path(self.body['secrets_file']).read_bytes()
        result=self.install();self.assertEqual(result['status'],'USERID_OPERATOR_VIEWS_ONLINE',result)
        self.assertFalse(result['login_required']);self.assertTrue(result['web_credentials_removed'])
        new_config=self.c.read(self.new_config);opened=self.c.read(new_config['secrets_file'])
        self.assertNotIn('web_auth',opened)
        self.assertEqual(source_secret,Path(self.body['secrets_file']).read_bytes())
        from urllib.request import build_opener,ProxyHandler
        with build_opener(ProxyHandler({})).open('http://127.0.0.1:5022/cases?view=services',timeout=6) as response:
            self.assertEqual(response.status,200);self.assertIsNone(response.headers.get('WWW-Authenticate'))
        self.assertTrue(result['processing_all_running']);self.assertTrue(result['processing_pids_preserved'])
        after=self.preserved()
        until=time.monotonic()+15
        while time.monotonic()<until and (int(after['source']['next_ns'])<=int(before['source']['next_ns']) or
                after['source']['last_analysis_ns']==before['source']['last_analysis_ns']):
            time.sleep(.2);after=self.inspect()
        self.assertGreater(int(after['source']['next_ns']),int(before['source']['next_ns']))
        self.assertNotEqual(after['source']['last_analysis_ns'],before['source']['last_analysis_ns'])
        for view in ('services','users','all'):self.assertEqual(result['pages']['/cases?view='+view],200)
        undone=self.install(rollback=True)
        self.assertEqual(undone['status'],'USERID_PREVIOUS_WEB_RESTORED',undone)
        self.preserved()
        self.assertFalse(undone['source_attempts_reset']);self.assertFalse(undone['checkpoint_rewritten_by_controller'])

    def test_read_failure_after_switch_restores_previous_web_without_stopping_processing(self):
        c,_=tool.load_controller(Path(tool.__file__).with_name('install_userid_viewer.py'))
        def fail(config,*,familiar):
            if familiar:raise ValueError('SYNTHETIC_VIEWS_CHECK_FAILED')
            return {'/readiness':200}
        c.verify_pages=fail
        with patch.object(tool,'load_controller',return_value=(c,Path(c.__file__))):
            result=self.install()
        self.assertEqual(result['status'],'USERID_WEB_INSTALL_NOT_COMPLETE',result)
        self.assertTrue(result['old_userid_web_restored'],result)
        self.preserved()

    cancel_ingest_publication=fixture.NativeWebInstall.cancel_ingest_publication

    def test_existing_cancelled_ingest_does_not_block_web_or_reset_attempts(self):
        clear,stopped,queue=self.cancel_ingest_publication();clear()
        checkpoint=Path(self.body['runtime']['data_root'])/'ingest.json'
        before=checkpoint.read_bytes()  # Canonical OS observation proved it stopped.
        result=self.install()
        self.assertEqual(result['status'],'USERID_OPERATOR_VIEWS_ONLINE',result)
        self.assertFalse(result['processing_all_running'])
        self.assertFalse(result['processing']['ingest']['running'])
        self.assertTrue(result['processing']['analysis']['running'])
        self.assertEqual(checkpoint.read_bytes(),before)
        self.assertEqual(self.inspect()['source']['next_ns'],stopped['source']['next_ns'])
        self.assertTrue(self.c.same_process(stopped['roles']['analysis'],self.inspect()['roles']['analysis']))

    def test_failed_index_attempt_resumes_same_staged_web_and_profiles_installed_reader(self):
        c,_=tool.load_controller(Path(tool.__file__).with_name('install_userid_viewer.py'))
        rpc=c.rpc
        def fail_index(root,config,sha,action,**kw):
            if action=='index':raise c.ControllerFailure(dict(error_type='LockNotAvailable',sqlstate='55P03'))
            return rpc(root,config,sha,action,**kw)
        with patch.object(tool,'load_controller',return_value=(c,Path(c.__file__))),patch.object(c,'rpc',side_effect=fail_index):
            failed=self.install()
        self.assertEqual(failed['status'],'USERID_WEB_INSTALL_NOT_COMPLETE')
        self.assertFalse(failed['web_switch_attempted'])
        before=self.inspect()
        result=self.install(profile_date='2026-11-26')
        self.assertEqual(result['status'],'USERID_OPERATOR_VIEWS_ONLINE',result)
        self.assertTrue(result['setup_baseline_refreshed'])
        self.assertTrue(result['web_profile_after']['all_pages_read_ok'])
        self.assertEqual(result['web_profile_after']['runtime_build'],'USERID-RUNTIME-20261205-VIEWER2')
        self.assertEqual(result['web_profile_after']['unknown_definition'],'DESTINATION_ABSENT')
        self.assertEqual(result['web_profile_after']['coverage']['windows'],0)
        self.assertTrue(Path(result['web_profile_report']).is_file())
        self.assertTrue(all(v['http_status']==200 for v in result['web_profile_after']['cases'].values()))
        self.preserved()
        self.assertGreaterEqual(int(self.inspect()['source']['next_ns']),int(before['source']['next_ns']))
