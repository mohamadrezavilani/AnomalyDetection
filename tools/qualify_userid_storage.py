"""Run WP02 against a newly initialized, disposable local PostgreSQL cluster.

Linux development tool. Never uses an existing cluster, production configuration
or an existing database. Reports aggregates only; capture paths remain private.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def fingerprint(config):
    import psycopg
    result = hashlib.sha256()
    tables = ("instance","schema_migrations","sources","windows","window_history","source_documents",
              "request_fragments","requests","behaviors","behavior_history","behavior_changes","late_evidence",
              "late_windows","analysis_windows","analysis_history","analysis_entities","analysis_entity_history","analysis_dependencies","findings","finding_history","feedback",
              "commit_observations","read_epochs","case_index","case_findings","case_services","case_projection_windows","review_submissions")
    with psycopg.connect(**config,autocommit=True) as conn:
        for table in tables:
            result.update(table.encode())
            with conn.cursor().copy(f"COPY (SELECT row_to_json(t)::text FROM userid.{table} t ORDER BY row_to_json(t)::text) TO STDOUT") as stream:
                for block in stream:
                    result.update(block)
    return result.hexdigest()


def captures(config, paths):
    from collections import Counter
    from userid_product.source import WindowFile
    from userid_product.extraction import extract_window, behavior_hash
    from userid_product.storage import Database,Repository
    db = Database(config,expected_database=config["dbname"],instance_id="wp02-native-test")
    repository = Repository(db)
    scope = "pishkhan24:production:core"
    windows = []
    for path in paths:
        started = time.perf_counter()
        certificate,extracted = extract_window(WindowFile(path),scope,str(time.time_ns()))
        if not windows:
            repository.create_source(scope,certificate["window_start_ns"])
        extracted_seconds = time.perf_counter()-started
        started = time.perf_counter()
        receipt = repository.publish(certificate,extracted,
            expected_publication_epoch=repository.source_status(scope)["publication_epoch"])
        windows.append(dict(start_ns=certificate["window_start_ns"],source_records=certificate["source_records"],
                            extraction_seconds=round(extracted_seconds,3),publication_seconds=round(time.perf_counter()-started,3),
                            receipt=receipt))
        print(json.dumps(dict(stage="CAPTURE_PUBLISHED",windows=len(windows),source_records=certificate["source_records"])),flush=True)
    from userid_product.analysis.runner import run_one
    analysis=[]
    while repository.select_work(scope):
        started=time.perf_counter();receipt=run_one(repository,scope)
        if receipt["status"]!="ANALYSIS_COMMITTED":raise RuntimeError("CAPTURE_ANALYSIS_NOT_COMMITTED")
        receipt["seconds"]=round(time.perf_counter()-started,3);analysis.append(receipt)
        print(json.dumps(dict(stage="CAPTURE_ANALYZED",windows=len(analysis),findings=receipt["findings"],seconds=receipt["seconds"])),flush=True)
    before = repository.source_status(scope)
    certificate,extracted = extract_window(WindowFile(paths[0]),scope,str(time.time_ns()))
    replay = repository.publish(certificate,extracted,expected_publication_epoch=before["publication_epoch"])
    if replay["status"]!="REPLAY_UNCHANGED" or before!=repository.source_status(scope):
        raise RuntimeError("REAL_CAPTURE_REPLAY_NOT_IDEMPOTENT")
    identities = Counter()
    states = Counter()
    signatures = []
    for row in db.conn.execute("SELECT body FROM userid.behaviors WHERE source_scope=%s ORDER BY body->>'request_id'",(scope,)):
        body = row["body"]
        identities[body["identity"]["status"]] += 1
        states[body["state"]] += 1
        signatures.append(behavior_hash(body))
    from compact_behavior.extract import digest
    count = lambda table: db.conn.execute(f"SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s",(scope,)).fetchone()["n"]
    result = dict(windows=windows,source_records=sum(w["source_records"] for w in windows),
        logical_requests=count("requests"),document_manifests=count("source_documents"),
        identity_status=dict(identities),behavior_state=dict(states),normalized_behavior_digest=digest(signatures),
        replay_status=replay["status"],state_after_replay_unchanged=True,analysis=analysis)
    from tools.profile_userid_history import profile
    result['recurrence_profile']=profile(repository,scope)
    db.close()
    return result


def start_cluster(pg_bin, data_dir, config, env, port, log):
    """Wait only for the known post-SIGKILL shared-memory shutdown race."""
    import psycopg
    retries = 0
    deadline = time.monotonic() + 30
    for attempt in range(5):
        if time.monotonic() >= deadline:
            break
        log.flush()
        offset = os.lseek(log.fileno(), 0, os.SEEK_END)
        process = subprocess.Popen(
            [str(pg_bin / "postgres"), "-D", str(data_dir), "-c", "unix_socket_directories=",
             "-c", "listen_addresses=127.0.0.1", "-c", f"port={port}"],
            env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    with Path(log.name).open(encoding="utf-8", errors="replace") as diagnostic:
                        diagnostic.seek(offset)
                        detail = diagnostic.read(65536)
                    if ("FATAL:  pre-existing shared memory block" in detail
                            and "is still in use" in detail and attempt < 4):
                        retries += 1
                        time.sleep(.2 * (attempt + 1))
                        break
                    raise RuntimeError("ISOLATED_POSTGRESQL_START_FAILED")
                try:
                    with psycopg.connect(**dict(config, dbname="postgres"), connect_timeout=1) as connection:
                        directory = connection.execute("SHOW data_directory").fetchone()[0]
                    if Path(directory).resolve() != data_dir.resolve():
                        raise RuntimeError("ISOLATED_POSTGRESQL_DIRECTORY_MISMATCH")
                    if process.poll() is None:
                        return process, retries
                except psycopg.OperationalError:
                    time.sleep(.1)
            else:
                raise RuntimeError("ISOLATED_POSTGRESQL_START_TIMEOUT")
        except Exception:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=10)
            raise
    raise RuntimeError("ISOLATED_POSTGRESQL_START_TIMEOUT")


def main(argv=None):
    import psycopg
    from psycopg.conninfo import make_conninfo
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin",type=Path,required=True)
    parser.add_argument("--pg-share",type=Path,required=True)
    parser.add_argument("--pg-library-path",type=Path)
    parser.add_argument("--report",type=Path,required=True)
    parser.add_argument("--capture",type=Path,action="append",default=[])
    parser.add_argument("--web",action="store_true",help="Include WP04 native HTTP/read-model tests")
    parser.add_argument("--browser",action="store_true",help="Also exercise WP04 with actual Chromium")
    parser.add_argument("--runtime",action="store_true",help="Also exercise WP05 processes and actual backup/restore")
    parser.add_argument("--capacity",action="store_true",help="Also exercise a separate synthetic 8064-window reference database")
    parser.add_argument("--recovery-rounds",type=int,default=1,choices=range(1,21),help="Repeat SIGKILL/restart with an unchanged-data check after every round")
    args = parser.parse_args(argv)
    if os.name!="posix":
        parser.error("local cluster harness requires Linux; use explicit test DSN on other platforms")
    cluster = Path(tempfile.mkdtemp(prefix="p24-userid-test-pg-"))
    env = dict(os.environ)
    if args.pg_library_path:
        env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None,(str(args.pg_library_path),env.get("LD_LIBRARY_PATH"))))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port = sock.getsockname()[1]
    config = dict(host="127.0.0.1",port=port,user="p24_userid_test_owner",dbname="p24_userid_test_wp02")
    server = None
    log = (cluster/"server.log").open("w")
    transient_startup_retries=0
    def start():
        nonlocal transient_startup_retries
        process,retries=start_cluster(args.pg_bin,cluster/'data',config,env,port,log)
        transient_startup_retries+=retries
        return process
    completed=False
    try:
        subprocess.run([str(args.pg_bin/"initdb"),"-D",str(cluster/"data"),"-L",str(args.pg_share),
            "--no-locale","--encoding=UTF8","--auth-local=trust","--auth-host=trust","-U",config["user"]],
            env=env,stdout=log,stderr=subprocess.STDOUT,check=True)
        server = start()
        with psycopg.connect(**dict(config,dbname="postgres"),autocommit=True) as connection:
            connection.execute("CREATE DATABASE p24_userid_test_wp02")
            pg_version = connection.execute("SHOW server_version").fetchone()[0]
        test_env = dict(env,P24_USERID_TEST_DSN=make_conninfo(**config),P24_USERID_TEST_PG_BIN=str(args.pg_bin))
        test_log = args.report.with_suffix(".tests.log")
        with test_log.open("w",encoding="utf-8") as output:
            modules=["tests.test_userid_storage_pg","tests.test_userid_analysis_pg"]
            if args.web or args.browser:modules.append("tests.test_userid_web_pg")
            if args.browser:modules.append("tests.test_userid_web_browser")
            if args.runtime:modules.append("tests.test_userid_runtime_pg")
            tests = subprocess.run([sys.executable,"-B","-m","unittest","-v",*modules],
                cwd=ROOT,env=test_env,stdout=output,stderr=subprocess.STDOUT)
        if tests.returncode:
            print(json.dumps(dict(status="NATIVE_TESTS_FAILED",test_log=str(test_log))),flush=True)
            return tests.returncode
        report = dict(status="NATIVE_VERIFIED",postgresql_version=pg_version,native_test_log=str(test_log))
        if args.capture:
            report["real_capture_replay"] = captures(config,args.capture)
        if args.capacity:
            from tools.qualify_userid_capacity import qualify
            report['reference_capacity']=qualify(config)
        before = fingerprint(config)
        rounds=[]
        for index in range(args.recovery_rounds):
            os.killpg(server.pid,signal.SIGKILL)
            server.wait(timeout=10)
            server = start()
            after = fingerprint(config)
            if before!=after:raise RuntimeError("CRASH_RECOVERY_DATA_MISMATCH")
            rounds.append(dict(round=index+1,fingerprint_equal=True))
        report.update(crash_restart_fingerprint_match=True,durable_data_fingerprint=after,
            recovery_rounds=rounds,transient_startup_retries=transient_startup_retries)
        args.report.write_text(json.dumps(report,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
        completed=True
        print(json.dumps(dict(status=report["status"],crash_restart_fingerprint_match=True,report=str(args.report))),flush=True)
        return 0
    finally:
        if server is not None and server.poll() is None:
            os.killpg(server.pid,signal.SIGTERM)
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(server.pid,signal.SIGKILL)
                server.wait(timeout=10)
        log.close()
        shutil.copyfile(cluster/'server.log',args.report.with_suffix('.postgres.log'))
        if completed:shutil.rmtree(cluster)
        else:
            print(json.dumps(dict(status='DISPOSABLE_CLUSTER_RETAINED_FOR_DIAGNOSIS',path=str(cluster))),flush=True)


if __name__=="__main__":
    raise SystemExit(main())
