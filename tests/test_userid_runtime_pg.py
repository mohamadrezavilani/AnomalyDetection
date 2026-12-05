"""Actual WP05 transactions, processes, HTTP, finite work and backup/restore."""
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import urlopen
import uuid

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row

from compact_behavior.extract import instant, iso
from userid_product.runtime.config import Settings
from userid_product.runtime.files import read, save
from userid_product.runtime.operations import prepare, probe
from userid_product.runtime.processes import start, stop, status, owned, Lease
from userid_product.runtime.workers import ingest_step, history_step, available_end
from userid_product.runtime.backup import backup, restore, fingerprint, legacy_backup, legacy_restore
from userid_product.storage import Database, Repository
from userid_product.analysis.runner import run_one
from .userid_runtime_fixtures import configuration, change, CODE
from .userid_storage_fixtures import T, FIVE, hit


def wait(predicate, seconds=30):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        value = predicate()
        if value:
            return value
        time.sleep(.1)
    raise AssertionError("SYNTHETIC_RUNTIME_CONDITION_NOT_REACHED")


class Source:
    def __init__(self, config, begin, end, **_):
        self.count = 0
        self.metadata = dict(window_start=iso(begin), window_end=iso(end),
                             complete=True, count=1, method="export")
        self.begin = begin

    def records(self):
        self.count += 1
        yield hit(rid=(self.begin//FIVE) % (2**120), doc=str(self.begin), start=self.begin)


class FakeElastic(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_DELETE(self):
        self.answer(dict(succeeded=True))

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(size)) if size else {}
        if "/_pit" in self.path:
            self.answer(dict(id="synthetic-pit"))
            return
        if self.path.startswith("/_search"):
            at = instant(body["query"]["range"]["@timestamp"]["gte"])
            rows = [] if "search_after" in body else [
                dict(hit(rid=at//FIVE, doc=str(at), start=at), sort=[1])]
            self.answer(dict(pit_id="synthetic-pit", timed_out=False,
                _shards=dict(total=1, successful=1, failed=0),
                hits=dict(total=dict(value=1, relation="eq"), hits=rows)))
            return
        self.send_error(404)

    def answer(self, data):
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


from .userid_lock_wait import SourceLockOracles
from .userid_fence_wait import PublicationFenceOracles


class NativeRuntime(SourceLockOracles,PublicationFenceOracles,unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        dsn = os.environ.get("P24_USERID_TEST_DSN")
        if not dsn:
            raise RuntimeError("P24_USERID_TEST_DSN_REQUIRED_NO_SKIP")
        cls.connection = conninfo_to_dict(dsn)
        if not cls.connection["dbname"].startswith("p24_userid_test_"):
            raise RuntimeError("ISOLATED_TEST_DATABASE_REQUIRED")
        db = Database(cls.connection, expected_database=cls.connection["dbname"],
                      instance_id="wp02-native-test", bootstrap=True)
        db.migrate()
        db.close()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="p24-runtime-native-")
        self.addCleanup(self.tmp.cleanup)
        self.folder = Path(self.tmp.name)
        self.scope = "p24:runtime:" + uuid.uuid4().hex
        self.cfg = configuration(self.folder, self.connection, scope=self.scope)
        prepare(self.cfg, apply=True)
        self.db = Database(self.connection, expected_database=self.connection["dbname"], instance_id="wp02-native-test")
        self.addCleanup(self.db.close)
        self.repo = Repository(self.db)
        self.addCleanup(self.cleanup_processes)

    def cleanup_processes(self):
        if any(v["running"] for v in status(self.cfg).values()):
            # The live supervisor also briefly owns control.lock. A cleanup
            # collision is retried; actual stop failures still fail the test.
            until=time.monotonic()+5
            while True:
                try:
                    stop(self.cfg)
                    break
                except ValueError as exc:
                    if str(exc)!="CONTROLLER_BUSY" or time.monotonic()>=until:raise
                    time.sleep(.05)
        save(self.cfg.data / "archive-desired.json", dict(enabled=False))
        from userid_product.runtime.archive import archive_running
        wait(lambda: not archive_running(self.cfg), 15)

    def test_prepare_is_idempotent_and_rejects_another_instance(self):
        before = self.repo.source_status(self.scope)
        prepare(self.cfg, apply=True)
        self.assertEqual(self.repo.source_status(self.scope), before)
        other = change(self.cfg, runtime={**self.cfg.runtime, "instance_id": "wrong-owner"})
        with self.assertRaisesRegex(ValueError, "OWNER_MISMATCH"):
            prepare(other, apply=True)

    def test_actual_analysis_process_survives_publication_lock_timeout(self):
        self.cfg=configuration(self.folder/'contention',self.connection,scope=self.scope+':contention',roles=['analysis'])
        cfg=self.cfg;self.scope=cfg.scope;prepare(cfg,apply=True)
        ingest_step(cfg,self.repo,reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
        with self.repo.transaction():
            self.repo._lock(self.scope)
            start(cfg)
            waiting=wait(lambda: (status(cfg).get('analysis') or {}).get('last_result',{}).get('status')=='WAITING_FOR_SOURCE_LOCK',18)
            observed=status(cfg)['analysis'];pid=observed['pid']
            self.assertTrue(waiting);self.assertTrue(observed['running'])
            self.assertIsNotNone(self.repo.select_work(self.scope))
        wait(lambda:self.repo.select_work(self.scope) is None,20)
        self.assertEqual(status(cfg)['analysis']['pid'],pid)
        self.assertTrue(status(cfg)['analysis']['running'])

    def test_finite_overlap_and_no_polling_of_caught_up_windows(self):
        receipts = []
        for _ in range(20):
            receipt = ingest_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+3*FIVE+60_000_000_000)
            receipts.append(receipt)
            if receipt["status"] == "IDLE":
                break
        self.assertEqual(int(self.repo.source_status(self.scope)["next_ns"]), T+3*FIVE)
        fresh = [r for r in receipts if r.get("recheck") is False]
        checks = [r for r in receipts if r.get("recheck") is True]
        self.assertEqual(len(fresh), 3)
        self.assertEqual(len(checks), 3)  # First two windows receive two/one rechecks.
        self.assertTrue(all(r["status"] == "REPLAY_UNCHANGED" for r in checks))
        before = self.repo.source_status(self.scope)
        with patch("userid_product.runtime.workers.capture", side_effect=AssertionError("NO_RECHECK_LOOP")):
            for _ in range(5):
                self.assertEqual(ingest_step(self.cfg, self.repo, now_ns=T+3*FIVE+60_000_000_000)["status"], "IDLE")
        self.assertEqual(before, self.repo.source_status(self.scope))

    def test_oldest_planned_recheck_applies_late_input_once_after_reconnect_and_reaches_fourth_window(self):
        now = T+4*FIVE+60_000_000_000
        for _ in range(4):
            ingest_step(self.cfg,self.repo,reader_factory=Source,now_ns=now)
        self.assertEqual(int(self.repo.source_status(self.scope)["next_ns"]),T+3*FIVE)
        jobs = read(self.cfg.data/"ingest.json")["jobs"]
        self.assertEqual(jobs[0]["start_ns"],str(T))
        class Late(Source):
            def __init__(self,*args,**kwargs):
                super().__init__(*args,**kwargs)
                if self.begin==T:self.metadata["count"]=2
            def records(self):
                yield from super().records()
                if self.begin==T:
                    self.count+=1
                    yield hit(rid=(T//FIVE) % (2**120),doc="late-input",start=T,message='Input:{"BillID":"synthetic"}')
        # Read the persisted pre-restart queue through a new config and connection.
        cfg = Settings.load(self.cfg.path)
        restarted = Database(self.connection,expected_database=self.connection["dbname"],instance_id="wp02-native-test")
        self.addCleanup(restarted.close)
        repo = Repository(restarted)
        receipt = ingest_step(cfg,repo,reader_factory=Late,now_ns=now)
        self.assertEqual(receipt["changed_behaviors"],1)
        rid=f"{(T//FIVE) % (2**120):032x}"
        self.assertEqual(repo.get_behavior(self.scope,rid)["revision"],2)
        from userid_product.runtime.workers import capture
        before = repo.source_status(self.scope)
        self.assertEqual(capture(cfg,repo,T,reader_factory=Late)["status"],"REPLAY_UNCHANGED")
        self.assertEqual(repo.source_status(self.scope),before)
        ingest_step(cfg,repo,reader_factory=Late,now_ns=now)
        fourth=ingest_step(cfg,repo,reader_factory=Late,now_ns=now)
        self.assertFalse(fourth["recheck"])
        self.assertEqual(fourth["window_start_ns"],str(T+3*FIVE))
        self.assertEqual(repo.get_behavior(self.scope,rid)["revision"],2)

    def test_r16_final_discard_is_persisted_as_exception_and_not_correction(self):
        cfg=change(self.cfg,runtime={**self.cfg.runtime,"enabled_roles":["history","supervisor"]},history=dict(start_ns=str(T),end_ns=str(T+FIVE)))
        for _ in range(40):
            receipt=ingest_step(cfg,self.repo,reader_factory=Source,now_ns=T+7*FIVE+60_000_000_000)
            if receipt["status"]=="IDLE":break
        for _ in range(40):
            if run_one(self.repo,self.scope)["status"]=="IDLE":break
        class Late(Source):
            def __init__(self,*a,**kw):super().__init__(*a,**kw);self.metadata["count"]=2
            def records(self):
                yield from super().records();self.count+=1
                yield hit(rid=T//FIVE,doc="late-history",start=T,message='Input:{"Identifier":"late"}')
        receipt=history_step(cfg,self.repo,reader_factory=Late,now_ns=T+7*FIVE+60_000_000_000)
        self.assertEqual(receipt["status"],"LATE_WINDOW_DISCARDED")
        self.assertEqual(receipt["completion_status"],"COMPLETE_WITH_EXCEPTIONS")
        self.assertEqual(receipt["counts"]["corrected"],0)
        resumed=history_step(Settings.load(cfg.path),self.repo,now_ns=T+7*FIVE+60_000_000_000)
        self.assertEqual(resumed["status"],"COMPLETE_WITH_EXCEPTIONS")
        self.assertEqual(resumed["counts"]["discarded"],1)

    def test_partial_source_has_no_cursor_or_behavior_commit_and_three_attempt_cap(self):
        class Broken(Source):
            def records(self):
                yield from super().records()
                raise TimeoutError("synthetic-private-message")
        before = self.repo.source_status(self.scope)
        for _ in range(3):
            with self.assertRaises(TimeoutError):
                ingest_step(self.cfg, self.repo, reader_factory=Broken, now_ns=T+FIVE+60_000_000_000)
        with self.assertRaisesRegex(ValueError, "ATTEMPTS_EXHAUSTED"):
            ingest_step(self.cfg, self.repo, reader_factory=Broken, now_ns=T+FIVE+60_000_000_000)
        self.assertEqual(before, self.repo.source_status(self.scope))
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.behaviors WHERE source_scope=%s", (self.scope,)).fetchone()["n"], 0)
        from userid_product.runtime.operations import retry_source
        self.assertEqual(retry_source(self.cfg, apply=True)["status"], "EXPLICIT_RETRY_BUDGET_RESET")
        self.assertEqual(ingest_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)["status"], "PUBLISHED")

    def test_recover_committed_cursor_after_lost_local_ack(self):
        ingest_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)
        save(self.cfg.data / "ingest.json", dict(jobs=[dict(start_ns=str(T), attempts=3, fresh=True)]))
        with patch("userid_product.runtime.workers.capture", side_effect=AssertionError("ALREADY_COMMITTED")):
            result = ingest_step(self.cfg, self.repo)
        self.assertEqual(result["status"], "RECOVERED_COMMITTED_WINDOW")

    def test_history_waits_then_completes_without_rewinding_source(self):
        ingest_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)
        self.cfg = change(self.cfg, history=dict(start_ns=str(T), end_ns=str(T+FIVE)),
                          runtime={**self.cfg.runtime, "enabled_roles": ["web", "history", "supervisor"]})
        prepare(self.cfg, apply=True)
        waited = history_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)
        self.assertEqual(waited["status"], "WAITING_FOR_LIVE_AND_ANALYSIS")
        run_one(self.repo, self.scope)
        before = self.repo.source_status(self.scope)
        done = history_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)
        self.assertTrue(done["history_complete"])
        self.assertEqual(before, self.repo.source_status(self.scope))
        self.assertEqual(history_step(self.cfg, self.repo)["status"], "COMPLETE")

    def test_database_role_lease_prevents_duplicate_worker(self):
        save(self.cfg.data / "desired.json", dict(roles=["web"]))
        first = Lease(self.cfg, "web", "a"*32)
        try:
            with self.assertRaisesRegex(ValueError, "ALREADY_LEASED"):
                Lease(self.cfg, "web", "b"*32)
        finally:
            first.close()

    def test_actual_elastic_workers_analysis_web_restart_and_instance_stop(self):
        import psutil
        server = ThreadingHTTPServer(("127.0.0.1", 0), FakeElastic)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        at = available_end(self.cfg)-2*FIVE
        # The existing synthetic source is replaced by a distinct explicit scope.
        self.scope += ":pipeline"
        self.cfg = configuration(self.folder / "pipeline", self.connection, scope=self.scope, start=at,
            roles=["ingest", "analysis", "web", "supervisor"],
            elastic=dict(host="http://127.0.0.1:"+str(server.server_port), index_pattern="synthetic-*"))
        prepare(self.cfg, apply=True)
        started = start(self.cfg)
        self.assertEqual(started["status"], "STARTED")
        wait(lambda: int(self.repo.source_status(self.scope)["next_ns"]) >= at+2*FIVE and
             self.repo.select_work(self.scope) is None, 40)
        with urlopen("http://127.0.0.1:5022/api/v1/status", timeout=4) as response:
            payload = json.load(response)
            self.assertEqual(response.headers["X-P24-Instance"], self.cfg.instance)
        self.assertIsNotNone(payload["data"]["latest"])
        other = configuration(self.folder / "other-installation", self.connection, scope=self.scope+":other",
                              roles=["analysis"], start=at)
        prepare(other, apply=True)
        start(other)
        self.addCleanup(lambda: stop(other) if any(v["running"] for v in status(other).values()) else None)
        before = status(self.cfg)["ingest"]
        self.assertTrue(owned(self.cfg, "ingest", before))
        psutil.Process(before["pid"]).kill()
        wait(lambda: status(self.cfg)["ingest"].get("pid") != before["pid"] and status(self.cfg)["ingest"]["running"])
        self.assertEqual(start(self.cfg)["status"], "STARTED")
        cursor = self.repo.source_status(self.scope)
        self.assertEqual(stop(self.cfg)["status"], "STOPPED")
        self.assertEqual(self.repo.source_status(self.scope), cursor)
        self.assertFalse(any(v["running"] for v in status(self.cfg).values()))
        self.assertTrue(status(other)["analysis"]["running"])

    def test_backup_restore_preserves_rows_revisions_feedback_and_sequences(self):
        pg_bin = os.environ.get("P24_USERID_TEST_PG_BIN")
        if not pg_bin:
            raise RuntimeError("P24_USERID_TEST_PG_BIN_REQUIRED_NO_SKIP")
        ingest_step(self.cfg, self.repo, reader_factory=Source, now_ns=T+FIVE+60_000_000_000)
        run_one(self.repo, self.scope)
        before = fingerprint(self.db.conn)
        result = backup(self.cfg, pg_bin, apply=True)
        target = "p24_userid_test_restore_" + uuid.uuid4().hex[:12]
        self.addCleanup(self.drop_database, target)
        restored = restore(self.cfg, result["receipt"], target, pg_bin, apply=True)
        self.assertEqual(restored["status"], "RESTORE_VERIFIED")
        self.assertEqual(restored["contents"], before)
        self.assertEqual(fingerprint(self.db.conn), before)
        with self.assertRaises(ValueError):
            restore(self.cfg, result["receipt"], self.connection["dbname"], pg_bin, apply=True)
        with self.assertRaises(ValueError):
            restore(self.cfg, result["receipt"], target, pg_bin, apply=True)
        from userid_product.runtime.backup import execute
        receipts = list((self.cfg.data/"backups").glob("*/receipt.json"))
        def moving_sequence(*args, **kwargs):
            execute(*args, **kwargs)
            self.db.conn.execute("SELECT nextval(pg_get_serial_sequence('userid.feedback','feedback_id'))")
        with patch("userid_product.runtime.backup.execute", side_effect=moving_sequence):
            with self.assertRaisesRegex(ValueError, "BACKUP_SEQUENCE_ADVANCED"):
                backup(self.cfg, pg_bin, apply=True)
        self.assertEqual(len(list((self.cfg.data/"backups").glob("*/receipt.json"))), len(receipts))

    def drop_database(self, name):
        with psycopg.connect(**{**self.connection, "dbname": "postgres"}, autocommit=True) as c:
            c.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))

    def test_archive_is_select_only_keeps_saved_date_and_never_writes(self):
        from compact_ad.store import AnalysisStore
        from compact_product.config import Config
        from tests.test_compact_extract import row, extract
        from userid_product.runtime.archive import create_app, connect
        name = "p24_userid_test_legacy_" + uuid.uuid4().hex[:10]
        from userid_product.storage.database import create_database
        admin = {**self.connection, "dbname": "postgres"}
        create_database(admin, name)
        self.addCleanup(self.drop_database, name)
        old = {**self.connection, "dbname": name}
        legacy_config = Config(source_schema="p24_compact_runtime_test", ad_schema="p24_compact_ad_runtime_test")
        writer = AnalysisStore(old, schema=legacy_config.source_schema, ad_schema=legacy_config.ad_schema)
        self.addCleanup(writer.close)
        writer.init()
        from compact_behavior import inquiry
        from compact_product import case_selection
        raw = []
        for i, number in enumerate(["001"]*10+["002"]*8+["003"]*7+["004"]*5):
            raw.extend([row("archive-"+str(i), "s1", path=inquiry.CELL_SERVICE, at=iso(T+10**9)),
                row("archive-"+str(i), "s1", path="ClientAyanCoInquiry.MCIMobileBillInquiry",
                    at=iso(T+10**9), message='Input:{"MobileNumber":"'+number+'"}')])
        writer.publish("test", T, T+FIVE, extract(raw), len(raw))
        writer.step("test")
        cases, _, _ = case_selection.select(writer.conn, legacy_config, "test", T, T+FIVE)
        self.assertEqual(len(cases), 1)
        old_root = self.folder / "legacy-code"
        manifest = verify_legacy_files()
        for path in manifest:
            destination = old_root / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(CODE / path, destination)
        role = "p24_userid_archive_" + uuid.uuid4().hex[:8]
        with psycopg.connect(**old, autocommit=True) as c:
            c.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(role), sql.Literal("synthetic-archive-role-only")))
            self.addCleanup(self.drop_role, role)
            for schema in (legacy_config.source_schema, legacy_config.ad_schema):
                c.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(role)))
                c.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(role)))
                c.execute(sql.SQL("GRANT SELECT ON ALL SEQUENCES IN SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(role)))
        legacy = dict(code_root=str(old_root), project_root=str(old_root), database_name=name,
            source_schema=legacy_config.source_schema, ad_schema=legacy_config.ad_schema, stream_id="test", web_port=5021)
        self.cfg = change(self.cfg, legacy=legacy)
        private = read(self.cfg.body["secrets_file"])
        private["legacy_database"] = {**old, "user": role, "password": "synthetic-archive-role-only"}
        save(self.cfg.body["secrets_file"], private)
        prepare(self.cfg, apply=True)
        before = {s: fingerprint(writer.conn, s) for s in (legacy_config.source_schema, legacy_config.ad_schema)}
        app, observed = create_app(self.cfg)
        client = app.test_client()
        response = client.get("/incidents")
        self.assertEqual(response.status_code, 302)
        self.assertIn("date=2026-11-28", response.location)
        self.assertEqual(client.get(response.location).status_code, 200)
        detail = client.get("/cases/"+cases[0]["case_id"]+"?date=2026-11-28&days=1")
        self.assertEqual(detail.status_code, 200)
        self.assertIn('class="key">001</bdi>', detail.get_data(as_text=True))
        self.assertIn("نمایش آرشیوی", detail.get_data(as_text=True))
        self.assertEqual(client.get("/healthz").headers["X-P24-Archive"], "read-only")
        self.assertEqual(client.post("/incidents/synthetic/feedback", data={}).status_code, 405)
        self.assertEqual(client.get("/").status_code, 200)
        readonly = connect(self.cfg)
        try:
            with self.assertRaises(psycopg.errors.ReadOnlySqlTransaction):
                readonly.execute("CREATE TABLE must_not_exist(id integer)")
        finally:
            readonly.close()
        after = {s: fingerprint(writer.conn, s) for s in before}
        self.assertEqual(before, after)
        self.assertTrue(observed["role_select_only"])
        pg_bin = os.environ.get("P24_USERID_TEST_PG_BIN")
        if not pg_bin:
            raise RuntimeError("P24_USERID_TEST_PG_BIN_REQUIRED_NO_SKIP")
        # An isolated synthetic freeze is used to exercise the post-freeze
        # backup path; this is not a production acceptance receipt.
        save(self.cfg.data / "legacy-frozen.json", dict(instance_id=self.cfg.instance,
             config_hash=self.cfg.config_hash, final_backup_restore="PENDING"))
        snapshot = legacy_backup(self.cfg, pg_bin, apply=True)
        target = "p24_userid_test_archive_restore_" + uuid.uuid4().hex[:8]
        self.addCleanup(self.drop_database, target)
        receipt = legacy_restore(self.cfg, snapshot["receipt"], target, pg_bin, apply=True)
        self.assertEqual(receipt["status"], "LEGACY_RESTORE_AND_PRESERVATION_VERIFIED")
        self.assertEqual(receipt["contents"], before)
        self.assertEqual(read(self.cfg.data / "legacy-frozen.json")["final_backup_restore"], "VERIFIED")
        import subprocess
        import sys
        from userid_product.runtime.archive import archive_running
        save(self.cfg.data / "archive-desired.json", dict(enabled=True))
        with (self.folder/"archive-process.log").open("w") as output:
            child = subprocess.Popen([sys.executable, "-X", "utf8", "-B", "-m", "userid_product.runtime",
                "archive-web", "--config", str(self.cfg.path)], cwd=CODE, stdout=output, stderr=subprocess.STDOUT)
            try:
                wait(lambda: archive_running(self.cfg) and read(self.cfg.data/"archive.json").get("status")=="ARCHIVE_LISTENING")
                self.assertEqual(start(self.cfg)["status"], "STARTED")
                self.assertEqual(stop(self.cfg)["status"], "STOPPED")
                self.assertTrue(archive_running(self.cfg))
                with urlopen("http://127.0.0.1:5021/healthz", timeout=4) as reply:
                    self.assertEqual(reply.headers["X-P24-Archive"], "read-only")
            finally:
                save(self.cfg.data / "archive-desired.json", dict(enabled=False))
                child.wait(timeout=15)
        self.assertEqual(child.returncode, 0)
        with writer.conn.transaction():
            writer.conn.execute(sql.SQL("GRANT UPDATE ON ALL TABLES IN SCHEMA {} TO {}").format(
                sql.Identifier(legacy_config.source_schema), sql.Identifier(role)))
        with self.assertRaisesRegex(ValueError, "ARCHIVE_ROLE_CAN_WRITE"):
            create_app(self.cfg)
        writer.close()

    def drop_role(self, role):
        # DROP OWNED applies only to this synthetic role in its disposable DB.
        with psycopg.connect(**{**self.connection, "dbname": "postgres"}, autocommit=True) as admin:
            databases = [r[0] for r in admin.execute("SELECT datname FROM pg_database WHERE datname LIKE 'p24_userid_test_legacy_%%'").fetchall()]
        for database in databases:
            with psycopg.connect(**{**self.connection, "dbname": database}, autocommit=True) as c:
                c.execute(sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role)))
        with psycopg.connect(**{**self.connection, "dbname": "postgres"}, autocommit=True) as c:
            c.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))


def verify_legacy_files():
    import json
    p = json.loads((CODE/"compact_product/MANIFEST.json").read_text())["files_sha256"]
    b = json.loads((CODE/"compact_behavior/MANIFEST.json").read_text())["files_sha256"]
    return set(p) | {"compact_behavior/"+n for n in b} | {"compact_product/MANIFEST.json", "compact_behavior/MANIFEST.json"}
