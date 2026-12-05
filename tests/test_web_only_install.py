"""Portable installer guards and actual Windows delete-sharing semantics."""
from copy import deepcopy
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import subprocess
import sys
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from tools import install_userid_web as tool


def process(pid, role):
    return dict(pid=pid,token=str(pid).zfill(32),created_at=1.,instance_id='synthetic',running=True,state='WAITING',failure=None,role=role)


class PortableWebInstall(unittest.TestCase):
    def test_explicit_recovery_requires_owned_known_cancellation_and_unspent_attempts(self):
        record=dict(instance_id='synthetic',role='ingest',package=tool.OLD_SHA,state='BLOCKED',failure='POSTGRESQL_57014')
        queue=dict(jobs=[dict(start_ns='1800000000000',attempts=1,fresh=True)])
        original=deepcopy(queue)
        self.assertEqual(tool.recovery_job(record,queue,'synthetic'),queue['jobs'][0])
        self.assertEqual(queue,original)
        for field,value in [('instance_id','other'),('role','analysis'),('package','other'),
                            ('state','STOPPED'),('failure','SOURCE_WINDOW_ATTEMPTS_EXHAUSTED')]:
            altered=dict(record,**{field:value})
            with self.subTest(field=field),self.assertRaises(ValueError):tool.recovery_job(altered,queue,'synthetic')
        for attempts in (3,4,-1,True,'1'):
            altered=deepcopy(queue);altered['jobs'][0]['attempts']=attempts
            with self.subTest(attempts=attempts),self.assertRaisesRegex(ValueError,'BUDGET_NOT_RESET'):
                tool.recovery_job(record,altered,'synthetic')
        for jobs in ([],None,[None]):
            with self.assertRaisesRegex(ValueError,'PENDING_INGEST_JOB_REQUIRED'):
                tool.recovery_job(record,dict(jobs=jobs),'synthetic')

    def test_role_identity_and_health_are_required(self):
        before={r:process(i+1,r) for i,r in enumerate(tool.PROCESSING)}
        tool.require_processing(before,deepcopy(before))
        for field,value in [('pid',999),('token','a'*32),('created_at',2.),('running',False),('failure','BLOCKED'),('state','STOPPED')]:
            after=deepcopy(before);after['ingest'][field]=value
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,'COLLECTOR_CHANGED'):
                tool.require_processing(before,after)

    def test_baseline_requires_only_expected_running_roles(self):
        roles={r:process(i+1,r) for i,r in enumerate(('ingest','analysis','web','supervisor','history'))}
        for r in ('supervisor','history'):roles[r]['running']=False
        info=dict(config=dict(runtime=dict(enabled_roles=['ingest','analysis','web']),legacy=None),roles=roles,
                  desired=dict(roles=['web','ingest','analysis']))
        tool.validate_baseline(info)
        for name in ('supervisor','history'):
            altered=deepcopy(info);altered['roles'][name]['running']=True
            with self.assertRaisesRegex(ValueError,'UNEXPECTED_CONTROLLER'):tool.validate_baseline(altered)
        altered=deepcopy(info);altered['desired']['roles'].remove('analysis')
        with self.assertRaisesRegex(ValueError,'DESIRED_STATE'):tool.validate_baseline(altered)

    def test_paths_reject_shared_code_or_data(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);current=dict(runtime=dict(code_root=str(root/'old-code'),data_root=str(root/'old/data')))
            old,data,new,state=tool.paths(current)
            self.assertNotEqual(data,state/'data');self.assertNotEqual(new,old)
            for release,state in ((old,None),(root,None),(root/'old-code/sub',None),(None,data)):
                with self.assertRaisesRegex(ValueError,'OVERLAP'):tool.paths(current,release,state)

    def test_atomic_save_retries_sharing_failure_without_truncating_record(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'state.json';tool.save(path,{'revision':1})
            replace=tool.os.replace;calls=[]
            def transient(source,dest):
                calls.append(1)
                if len(calls)==1:
                    self.assertEqual(tool.read(path),{'revision':1})
                    raise PermissionError(13,'synthetic sharing failure')
                return replace(source,dest)
            with patch.object(tool.os,'replace',side_effect=transient):tool.save(path,{'revision':2})
            self.assertEqual(tool.read(path),{'revision':2});self.assertEqual(len(list(Path(name).iterdir())),1)

    def test_static_snapshot_consumption_holds_no_file_handle_on_windows(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'state.json';tool.save(path,{'revision':1})
            with tool.snapshot_stream(path) as old:
                tool.save(path,{'revision':2})
                self.assertEqual(json.loads(old.read()),{'revision':1})
            self.assertEqual(tool.read(path),{'revision':2})
            self.assertEqual(tool.read(path.parent/'absent.json',{}),{})

    def test_plan_does_not_stage_write_or_stop_workers(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);path=root/'deployment.json'
            body=dict(runtime=dict(code_root=str(root/'code'),data_root=str(root/'pilot/data')))
            path.write_text(json.dumps(body))
            with patch.object(tool,'rpc',return_value={}),patch.object(tool,'stage') as stage:
                result=tool.install(path,resume_receiver=True)
            self.assertEqual(result['status'],'USERID_WEB_INSTALL_PLAN');stage.assert_not_called()
            self.assertFalse((root/'pilot').exists());self.assertEqual(json.loads(path.read_text()),body)

    def test_public_failure_does_not_echo_private_exception_text(self):
        value=tool.failure(RuntimeError('password=private SELECT secret'))
        self.assertEqual(value,{'error_type':'RuntimeError'})
        self.assertEqual(tool.failure(ValueError('WEB_START_NOT_CONFIRMED'))['code'],'WEB_START_NOT_CONFIRMED')
        self.assertEqual(tool.failure(tool.ControllerFailure({'error_type':'PermissionError','winerror':5})),
                         {'error_type':'PermissionError','winerror':5})

    def test_switch_lock_excludes_another_controller(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'install.lock'
            with tool.file_lock(path):
                with self.assertRaisesRegex(ValueError,'WEB_CONTROLLER_BUSY'):
                    with tool.file_lock(path):pass
            with tool.file_lock(path):pass

    def test_only_transient_get_failures_are_retried_with_a_bound(self):
        config=dict(runtime=dict(source_scope='p24:synthetic'))
        with patch.object(tool,'http',side_effect=[HTTPError('synthetic',503,'timeout',{},None),b'ok']) as request,patch.object(tool.time,'sleep'):
            self.assertEqual(tool.verify_pages(config,familiar=False),{'/readiness':200})
            self.assertEqual(request.call_count,2)
        for code,calls in ((401,1),(500,1),(503,3)):
            with patch.object(tool,'http',side_effect=HTTPError('synthetic',code,'private',{},None)) as request,patch.object(tool.time,'sleep'):
                with self.assertRaises(HTTPError):tool.verify_pages(config,familiar=False)
                self.assertEqual(request.call_count,calls)

    def test_pinned_git_checkout_uses_lf_and_rejects_later_local_edits(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);source=root/'source';target=root/'release with spaces'
            def git(*args):return subprocess.check_output(['git',*map(str,args)],stderr=subprocess.DEVNULL,text=True).strip()
            git('init',source)
            (source/'synthetic.txt').write_bytes(b'original\n')
            git('-C',source,'add','synthetic.txt')
            git('-C',source,'-c','user.name=Synthetic','-c','user.email=synthetic@example.test','commit','-m','synthetic')
            commit=git('-C',source,'rev-parse','HEAD')
            with patch.object(tool,'ORIGIN',str(source)),patch.object(tool,'RELEASE',commit):
                tool.stage(target)
                self.assertEqual((target/'synthetic.txt').read_bytes(),b'original\n')
                self.assertEqual(git('-C',target,'config','--local','--get','core.autocrlf'),'false')
                tool.stage(target)
                (target/'synthetic.txt').write_text('changed')
                with self.assertRaisesRegex(ValueError,'LOCAL_CHANGES'):tool.stage(target)

    def test_windows_launcher_leaf_and_ambiguous_role_tokens(self):
        command=['python','-m','synthetic','--token','0'*32]
        rows=[dict(pid=10,ppid=1,created_at=1.,argv=command),dict(pid=11,ppid=10,created_at=1.1,argv=command)]
        self.assertEqual(tool.role_candidate(rows,command,'synthetic','ingest')['pid'],11)
        wrong=dict(pid=20,ppid=1,created_at=2.,argv=command[:-1]+['a'*32])
        with self.assertRaisesRegex(ValueError,'AMBIGUOUS'):tool.role_candidate(rows+[wrong],command,'synthetic','ingest')

    def test_actual_process_observer_never_opens_heartbeat_files(self):
        from userid_product.runtime.processes import command
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);package=root/'userid_product/runtime';package.mkdir(parents=True)
            (root/'userid_product/__init__.py').write_text('')
            (package/'__init__.py').write_text('')
            (package/'__main__.py').write_text('import time; time.sleep(30)')
            cfg=SimpleNamespace(body={'python_executable':sys.executable},path=root/'deployment.json',instance='synthetic',data=root/'not-created')
            child=subprocess.Popen(command(cfg,'ingest','a'*32),cwd=root,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                                   env={**os.environ,'PYTHONPATH':''})
            try:
                with patch.object(tool,'read',side_effect=AssertionError('heartbeat files must not be opened')):
                    info=tool.role_status(cfg,'ingest')
                    with self.assertRaisesRegex(ValueError,'INSPECTION_REQUIRES_INACTIVE_ROLE'):
                        tool.stopped_ingest(cfg)
                self.assertTrue(info['running']);self.assertEqual(info['token'],'a'*32)
                self.assertEqual(info['observation'],'CANONICAL_OS_PROCESS_ONLY')
                self.assertFalse(cfg.data.exists())
            finally:child.terminate();child.wait(10)
