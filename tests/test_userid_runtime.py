"""Portable isolation, ownership, finite scheduling and plan-only checks."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from userid_product.runtime.config import Settings, disjoint
from userid_product.runtime.files import read, save, lock
from userid_product.runtime.operations import prepare, owner
from userid_product.runtime.processes import command, owned, require_prepared
from userid_product.runtime.tasks import specification
from userid_product.runtime.version import verify
from userid_product.runtime.workers import available_end, error_code
from userid_product.runtime import RuntimeErrorCode
from .userid_runtime_fixtures import configuration, change, CODE
from .userid_storage_fixtures import T, FIVE


class PortableRuntime(unittest.TestCase):
    def test_only_publication_fence_conflict_becomes_a_waiting_receipt(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        from userid_product.runtime.workers import capture
        from userid_product.storage import StaleFence
        cfg=SimpleNamespace(scope='p24:test:fence-phase',body=dict(source_page_size=500,source_budget_seconds=15),secrets=lambda:{'elasticsearch':{}})
        repo=Mock();repo.source_status.return_value={'publication_epoch':1}
        with patch('userid_product.runtime.workers.extract_window',return_value=({},[])):
            repo.publish.side_effect=StaleFence('PUBLICATION_FENCE_CHANGED')
            self.assertEqual(capture(cfg,repo,T,reader_factory=Mock())['status'],'WAITING_FOR_PUBLICATION_FENCE')
            repo.publish.side_effect=StaleFence('ANALYSIS_SOURCE_REFERENCE_OR_DIRTY_FENCE_CHANGED')
            with self.assertRaises(StaleFence):capture(cfg,repo,T,reader_factory=Mock())
            with self.assertRaises(StaleFence):
                capture(cfg,repo,T,reader_factory=Mock(side_effect=StaleFence('PUBLICATION_FENCE_CHANGED')))
        repo.source_status.side_effect=StaleFence('PUBLICATION_FENCE_CHANGED')
        with self.assertRaises(StaleFence):capture(cfg,repo,T,reader_factory=Mock())

    def test_only_publication_lock_contention_becomes_a_waiting_receipt(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        from psycopg.errors import LockNotAvailable,QueryCanceled
        from userid_product.runtime.workers import capture
        from compact_behavior.extract import iso
        from tests.userid_storage_fixtures import hit
        class Reader:
            count=0
            def __init__(self,*args,**kwargs):
                self.metadata=dict(window_start=iso(T),window_end=iso(T+FIVE),complete=True,count=1,method='export')
            def records(self):
                self.count+=1;yield hit(start=T)
        cfg=SimpleNamespace(scope='p24:test:publication-phase',body=dict(source_page_size=500,source_budget_seconds=15),secrets=lambda:{'elasticsearch':{}})
        repo=Mock();repo.source_status.return_value={'publication_epoch':1}
        repo.publish.side_effect=LockNotAvailable('synthetic publication contention')
        self.assertEqual(capture(cfg,repo,T,reader_factory=Reader)['status'],'WAITING_FOR_SOURCE_LOCK')
        repo.publish.side_effect=QueryCanceled('synthetic statement timeout')
        with self.assertRaises(QueryCanceled):capture(cfg,repo,T,reader_factory=Reader)
        class SourceFailure(Reader):
            def records(self):raise LockNotAvailable('synthetic non-publication failure');yield
        with self.assertRaises(LockNotAvailable):capture(cfg,repo,T,reader_factory=SourceFailure)

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="p24-userid-runtime-")
        self.addCleanup(self.temporary.cleanup)
        self.folder = Path(self.temporary.name)
        self.cfg = configuration(self.folder)

    def write(self, body):
        self.cfg.path.write_text(json.dumps(body), encoding="utf-8")
        return Settings.load(self.cfg.path)

    def test_plan_does_not_create_data_connect_or_contact_source(self):
        with patch("userid_product.runtime.operations.Database", side_effect=AssertionError("MUST_NOT_CONNECT")):
            result = prepare(self.cfg)
        self.assertEqual(result["status"], "PLAN_ONLY")
        self.assertFalse(self.cfg.data.exists())
        self.assertEqual(result["legacy_action"], "NONE")

    def test_documented_deployment_example_is_valid_without_network_resolution(self):
        from contracts.userid.runtime import ROOT, validate_deployment
        validate_deployment(json.loads((ROOT/"example.json").read_text()))

    def test_contract_port_roles_and_database_are_not_relabelled(self):
        for field, value in (("web_port", 5021), ("task_prefix", "P24-CompactProduct"),
                             ("database_name", "p24_design_viewer"), ("enabled_roles", ["archive"])):
            body = deepcopy(self.cfg.body)
            body["runtime"][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.write(body)

    def test_actual_root_alias_is_rejected(self):
        alias = self.folder / "code-alias"
        try:
            alias.symlink_to(CODE, target_is_directory=True)
        except OSError:
            # Windows requires elevation for symlinks; the actual-root check is
            # still exercised without relying on that platform capability.
            alias = CODE / "userid_product"
        with self.assertRaisesRegex(ValueError, "ROOTS_OVERLAP"):
            disjoint(CODE, alias)

    def test_code_and_private_config_must_be_disjoint(self):
        body = deepcopy(self.cfg.body)
        body["secrets_file"] = str(CODE / "private-not-created.json")
        with self.assertRaisesRegex(ValueError, "OUTSIDE_CODE"):
            self.write(body)

    def test_history_is_explicit_finite_and_role_bound(self):
        for history, roles in ((dict(start_ns=str(T), end_ns=str(T+FIVE)), ["web"]),
                               (dict(start_ns=str(T), end_ns=str(T+289*FIVE)), ["history"])):
            body = deepcopy(self.cfg.body)
            body.update(history=history)
            body["runtime"]["enabled_roles"] = roles
            with self.assertRaises(ValueError):
                self.write(body)

    def test_duplicate_properties_and_nonfinite_values_are_rejected(self):
        for text in ('{"deployment_version":"x","deployment_version":"y"}', '{"value":NaN}'):
            self.cfg.path.write_text(text)
            with self.assertRaises(ValueError):
                Settings.load(self.cfg.path)

    def test_partial_records_do_not_replace_complete_control_record(self):
        path = self.folder / "control.json"
        save(path, dict(roles=["web"]))
        self.assertEqual(read(path), dict(roles=["web"]))
        with lock(self.folder / "operation.lock"):
            with self.assertRaisesRegex(ValueError, "CONTROLLER_BUSY"):
                with lock(self.folder / "operation.lock"):
                    pass

    def test_prepared_marker_binds_source_endpoint_not_password(self):
        self.cfg.data.mkdir()
        package = verify()
        save(self.cfg.data / "owner.json", owner(self.cfg, package))
        self.assertEqual(require_prepared(self.cfg)["source_sha256"], package["source_sha256"])
        private = json.loads(Path(self.cfg.body["secrets_file"]).read_text())
        private["elasticsearch"]["password"] = "synthetic-rotated-password"
        Path(self.cfg.body["secrets_file"]).write_text(json.dumps(private))
        require_prepared(self.cfg)
        private["elasticsearch"]["index_pattern"] = "different-source"
        Path(self.cfg.body["secrets_file"]).write_text(json.dumps(private))
        with self.assertRaisesRegex(ValueError, "PREPARE_REQUIRED"):
            require_prepared(self.cfg)

    def test_task_identity_has_instance_exact_python_and_config(self):
        a = specification(self.cfg)
        other = change(self.cfg, runtime={**self.cfg.runtime, "instance_id": "different-instance"})
        b = specification(other)
        self.assertNotEqual(a["name"], b["name"])
        self.assertIn(str(self.cfg.path), a["arguments"])
        self.assertEqual(a["cwd"], str(CODE))
        self.assertNotIn("password", a["arguments"])
        self.assertNotIn("compact_product", a["arguments"])

    def test_owned_process_rejects_pid_reuse_and_different_commands(self):
        import psutil
        p = psutil.Process()
        info = dict(instance_id=self.cfg.instance, pid=p.pid, created_at=p.create_time(), token="a"*32)
        with patch.object(psutil.Process, "cmdline", return_value=command(self.cfg, "web", info["token"])):
            self.assertTrue(owned(self.cfg, "web", info))
            self.assertFalse(owned(self.cfg, "analysis", info))
            self.assertFalse(owned(self.cfg, "web", {**info, "created_at": info["created_at"]-100}))
            self.assertFalse(owned(self.cfg, "web", {**info, "instance_id": "other"}))
        with patch.object(psutil.Process, "cmdline", return_value=[sys.executable, "-c", "pass"] + command(self.cfg, "web", "a"*32)[1:]):
            self.assertFalse(owned(self.cfg, "web", info))

    def test_stop_does_not_change_another_installations_desired_state(self):
        from userid_product.runtime.processes import stop
        self.cfg.data.mkdir()
        save(self.cfg.data/"owner.json", dict(instance_id="other-instance"))
        save(self.cfg.data/"desired.json", dict(roles=["ingest", "supervisor"]))
        with self.assertRaisesRegex(ValueError, "STOP_INSTALLATION_OWNER_MISMATCH"):
            stop(self.cfg)
        self.assertEqual(read(self.cfg.data/"desired.json")["roles"], ["ingest", "supervisor"])

    def test_event_window_does_not_advance_before_lag(self):
        self.assertEqual(available_end(self.cfg, T+FIVE+59_000_000_000), T)
        self.assertEqual(available_end(self.cfg, T+FIVE+60_000_000_000), T+FIVE)

    def test_public_error_omits_private_exception_text(self):
        self.assertEqual(error_code(ValueError("password=synthetic-secret")), "WORKER_OPERATION_FAILED")
        self.assertEqual(error_code(RuntimeErrorCode("SOURCE_WINDOW_ATTEMPTS_EXHAUSTED")), "SOURCE_WINDOW_ATTEMPTS_EXHAUSTED")

    def test_network_bind_requires_explicit_auth_and_enforces_it(self):
        from flask import Flask
        from userid_product.runtime.workers import access_control
        cfg = change(self.cfg, bind_host="0.0.0.0")
        with self.assertRaisesRegex(ValueError, "ACCESS_CREDENTIALS_REQUIRED"):
            cfg.secrets()
        private = json.loads(Path(cfg.body["secrets_file"]).read_text())
        private["web_auth"] = dict(username="synthetic-operator", password="synthetic-long-access-password")
        save(cfg.body["secrets_file"], private)
        app = Flask(__name__)
        access_control(app, cfg)
        app.add_url_rule("/", view_func=lambda: "private")
        client = app.test_client()
        self.assertEqual(client.get("/").status_code, 401)
        self.assertEqual(client.get("/", auth=("synthetic-operator", "wrong")).status_code, 401)
        self.assertEqual(client.get("/", auth=("synthetic-operator", "synthetic-long-access-password")).status_code, 200)

    def test_independent_web_only_viewer_can_open_without_changing_collector_auth(self):
        from flask import Flask
        from userid_product.runtime.workers import access_control
        cfg=change(self.cfg,bind_host='0.0.0.0',runtime={**self.cfg.runtime,'enabled_roles':['web']})
        self.assertNotIn('web_auth',cfg.secrets())
        app=Flask(__name__);access_control(app,cfg);app.add_url_rule('/',view_func=lambda:'open viewer')
        self.assertEqual(app.test_client().get('/').status_code,200)

    def test_cutover_requires_actual_matching_acceptance(self):
        from userid_product.runtime.legacy import acceptance
        path = self.folder / "qualification.json"
        save(path, dict(package_sha256=verify()["source_sha256"], native="PASS", browser="PASS",
                        recovery="PASS", capacity="NOT_RUN", legacy_restore="NOT_RUN"))
        with self.assertRaisesRegex(ValueError, "ACCEPTANCE_EVIDENCE_REQUIRED"):
            acceptance(self.cfg, path)

    def test_cli_plan_has_no_secret_or_mutation(self):
        result = subprocess.run([sys.executable, "-B", "-m", "userid_product.runtime", "start",
            "--config", str(self.cfg.path)], cwd=CODE, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertEqual(json.loads(result.stdout)["status"], "PLAN_ONLY")
        self.assertFalse(self.cfg.data.exists())
        self.assertNotIn("synthetic-runtime-secret", result.stdout + result.stderr)

    def legacy_fixture(self):
        from types import SimpleNamespace
        from userid_product.runtime.config import sha
        data=self.folder/"control";data.mkdir();(data/"logs").mkdir()
        legacy=dict(code_root=str(CODE),project_root=str(self.folder/"old"),web_port=5021)
        cfg=SimpleNamespace(data=data,code=CODE,path=self.folder/"deployment.json",config_hash="synthetic",instance="synthetic",
            body=dict(legacy=legacy,bind_host="127.0.0.1",python_executable=sys.executable))
        observed=dict(legacy=legacy,package=dict(build="pinned"),processes=[],tasks=[dict(name="P24-CompactProduct",sha256="xml",action_sha256="action",enabled=True)],
            database=dict(database="synthetic",connection_read_only=True,role_select_only=True,rows=dict(windows=1)),inventory_hash="observation")
        save(data/"archive.json",dict(status="ARCHIVE_LISTENING"))
        path=self.folder/"inventory.json";save(path,observed)
        return cfg,observed,path

    def test_r12_normal_database_progress_does_not_invalidate_ownership_plan(self):
        from userid_product.runtime import legacy
        cfg,observed,path=self.legacy_fixture()
        observed["database"]["rows"]["windows"]=2
        with patch.object(legacy,"inventory",return_value=observed),patch.object(legacy,"tasks") as tasks:
            result=legacy.freeze(cfg,path)
        self.assertEqual(result["status"],"PLAN_ONLY");tasks.assert_not_called()

    def test_r12_unverified_role_blocks_before_disabling_any_task(self):
        from userid_product.runtime import legacy
        cfg,observed,path=self.legacy_fixture()
        observed["processes"]=[dict(pid=999999,role="analysis",created_at=0,command_hash="unknown")]
        save(path,observed)
        with patch.object(legacy,"inventory",return_value=observed),patch.object(legacy,"tasks") as tasks:
            with self.assertRaisesRegex(RuntimeErrorCode,"STOP_TOKEN_UNVERIFIED"):
                legacy.freeze(cfg,path,apply=True,acceptance_path=self.folder/"acceptance.json")
        tasks.assert_not_called()
        self.assertFalse((cfg.data/"legacy-freeze-progress.json").exists())

    def test_r12_crash_after_disabling_task_can_resume_without_restarting_writers(self):
        from userid_product.runtime import legacy
        cfg,observed,path=self.legacy_fixture()
        attempts=[]
        def disable(*args,**kwargs):
            observed["tasks"][0]["enabled"]=False
            attempts.append(1)
            if len(attempts)==1:raise RuntimeError("synthetic interruption after task disable")
            return observed["tasks"]
        with patch.object(legacy,"inventory",side_effect=lambda *_:deepcopy(observed)),patch.object(legacy,"tasks",side_effect=disable),patch.object(legacy,"acceptance",return_value={}),patch("userid_product.runtime.processes.require_prepared"),patch("userid_product.runtime.archive.archive_running",return_value=True),patch.object(legacy.subprocess,"Popen") as popen:
            with self.assertRaisesRegex(RuntimeError,"synthetic interruption"):
                legacy.freeze(cfg,path,apply=True,acceptance_path=self.folder/"acceptance.json")
            self.assertEqual(read(cfg.data/"legacy-freeze-progress.json")["phase"],"PREFLIGHT_COMPLETE")
            result=legacy.freeze(cfg,path,apply=True,acceptance_path=self.folder/"acceptance.json")
        self.assertEqual(result["status"],"LEGACY_FROZEN_DATABASE_PRESERVED")
        self.assertEqual(read(cfg.data/"legacy-freeze-progress.json")["phase"],"ARCHIVE_LISTENING")
        self.assertFalse(observed["tasks"][0]["enabled"]);popen.assert_not_called()

    def test_r13_waiting_for_reference_never_advances_success_or_ack_time(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        from userid_product.runtime.workers import work
        stop=Mock();stop.is_set.side_effect=[False,True]
        lease=SimpleNamespace(cfg=self.cfg,role="analysis",stop=stop,update=Mock())
        with patch("userid_product.runtime.workers.database"),patch("userid_product.runtime.workers.Repository"),patch("userid_product.runtime.workers.run_one",return_value=dict(status="REFERENCE_REBUILD_REQUIRED")):
            work(lease)
        for call in lease.update.call_args_list:
            self.assertNotIn("last_success_ns",call.kwargs)
            self.assertNotIn("last_ack_ns",call.kwargs)


class WindowsTasks(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "Actual Task Scheduler is checked by the Windows CI job")
    def test_actual_scoped_task_install_run_disable(self):
        from userid_product.runtime.tasks import manage, powershell
        import uuid
        with tempfile.TemporaryDirectory(prefix="p24-userid-task-") as folder:
            cfg = configuration(folder, instance="test-" + uuid.uuid4().hex[:12])
            cfg.data.mkdir()
            save(cfg.data / "desired.json", dict(roles=[]))
            spec = specification(cfg)
            try:
                self.assertEqual(manage(cfg, "install", apply=True)["status"], "TASK_INSTALLED_NOT_STARTED")
                seen = manage(cfg, "inspect")
                self.assertTrue(seen["exists"])
                script = r"""
$ErrorActionPreference='Stop'
Start-ScheduledTask -TaskName $env:P24_UID_TEST_TASK
$limit=(Get-Date).AddSeconds(30)
do{Start-Sleep -Milliseconds 200;$info=Get-ScheduledTaskInfo -TaskName $env:P24_UID_TEST_TASK}while($info.LastRunTime.Year -lt 2020 -and (Get-Date) -lt $limit)
do{Start-Sleep -Milliseconds 200;$t=Get-ScheduledTask -TaskName $env:P24_UID_TEST_TASK}while($t.State -eq 'Running' -and (Get-Date) -lt $limit)
$info=Get-ScheduledTaskInfo -TaskName $env:P24_UID_TEST_TASK
@{result=$info.LastTaskResult} | ConvertTo-Json -Compress
"""
                self.assertEqual(powershell(script, dict(P24_UID_TEST_TASK=spec["name"]))["result"], 0)
                self.assertEqual(manage(cfg, "disable", apply=True)["status"], "TASK_DISABLED")
            finally:
                # Delete only this test's unique, action-checked Task.
                manage(cfg, "disable", apply=True)
                powershell(r"$ErrorActionPreference='Stop';Unregister-ScheduledTask -TaskName $env:P24_UID_TEST_TASK -Confirm:$false;@{status='REMOVED'}|ConvertTo-Json -Compress",
                           dict(P24_UID_TEST_TASK=spec["name"]))
