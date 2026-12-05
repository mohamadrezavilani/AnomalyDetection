"""Install the pinned familiar UI beside the accepted collecting release.

PLAN_ONLY by default. --apply changes only the web role and builds the explicit
concurrent IP index. --rollback restores the old UserID web, not Compact or its
workers. Ingest/analysis PIDs, configuration, source cursor and evidence remain
owned by the original release. No pip, migrations, Task or worker PID kills are used.

The parent uses the standard library. Private child RPCs load exactly one code
root in a fresh interpreter, so the two immutable packages cannot be mixed.
"""
import argparse
import base64
from contextlib import contextmanager
from copy import deepcopy
import hashlib
import io
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import build_opener, ProxyHandler, Request
from urllib.error import HTTPError, URLError
import uuid

RELEASE = "ab634128097e9b58babf98d923c9cb177a33a0ed"
ORIGIN = "https://github.com/mohamadrezavilani/AnomalyDetection.git"
OLD_SHA = "fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20"
WEB_SHA = "1a90a9d4a2f8a0715236889af10861a0d569bcf2fe5fdb1c6cce6c31c7f961b9"
FORMAT = "USERID-WEB-ONLY-INSTALL-1"
PROCESSING = ("ingest", "analysis")
SCRIPT = Path(__file__).resolve()


class ControllerFailure(ValueError):
    def __init__(self, details):
        self.details=details
        super().__init__(details.get("code","PRIVATE_CONTROLLER_FAILED"))


def signature(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":")).encode()).hexdigest()


def failure(exc):
    if isinstance(exc,ControllerFailure): return exc.details
    result = dict(error_type=type(exc).__name__)
    if isinstance(exc, ValueError) and re.fullmatch(r"[A-Z0-9_]{1,100}", str(exc)):
        result["code"] = str(exc)
    for name in ("errno", "winerror"):
        if type(getattr(exc, name, None)) is int: result[name] = getattr(exc, name)
    return result


def snapshot_stream(path):
    """Close static/control file handles before JSON parsing or consumption.

    Active heartbeat files are never opened: role_status uses OS processes.
    Delete sharing alone does not permit MoveFileEx replacement of an open
    destination on Windows (CPython issue 90161).
    """
    return io.BytesIO(Path(path).read_bytes())


def read(path, default=None):
    try:
        with snapshot_stream(path) as stream: return json.loads(stream.read().decode("utf-8-sig"))
    except FileNotFoundError: return default


def save(path, value):
    path = Path(path)
    fd, temp = tempfile.mkstemp(prefix=path.name+".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(value, out, ensure_ascii=False, sort_keys=True)
            out.flush(); os.fsync(out.fileno())
        until = time.monotonic()+5
        while True:
            try: os.replace(temp, path); break
            except PermissionError:
                if time.monotonic() >= until: raise
                time.sleep(.05)
    finally:
        if os.path.exists(temp): os.unlink(temp)


@contextmanager
def file_lock(path):
    """Same OS byte/flock protocol as the immutable runtime controllers."""
    with open(path, "a+b") as f:
        if os.fstat(f.fileno()).st_size == 0: f.write(b"\0"); f.flush()
        f.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError: raise ValueError("WEB_CONTROLLER_BUSY") from None
        try: yield
        finally:
            f.seek(0)
            if os.name == "nt": msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else: fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def role_candidate(rows, expected, instance, role):
    candidates=[]
    for row in rows:
        argv=row.get("argv") or []
        if len(argv)!=len(expected) or argv[1:-1]!=expected[1:-1]: continue
        token=argv[-1]
        if not isinstance(token,str) or not re.fullmatch(r"[a-f0-9]{32}",token): continue
        candidates.append(dict(pid=row["pid"],parent_pid=row["ppid"],created_at=row["created_at"],
                               token=token,instance_id=instance,role=role))
    if len({r["token"] for r in candidates})>1: raise ValueError("RUNTIME_ROLE_PROCESS_AMBIGUOUS")
    # Windows venv launcher and base interpreter may have identical argv. The
    # leaf is the runtime process, not its waiting launcher.
    parents={r["parent_pid"] for r in candidates}
    leaves=[r for r in candidates if r["pid"] not in parents]
    if len(leaves)>1: raise ValueError("RUNTIME_ROLE_PROCESS_AMBIGUOUS")
    return leaves[0] if leaves else {}


def process_rows():
    import psutil
    rows=[]
    for proc in psutil.process_iter(["pid","ppid","name","create_time","status"]):
        try:
            if not (proc.info.get("name") or "").lower().startswith("python") or proc.info.get("status")==psutil.STATUS_ZOMBIE: continue
            rows.append(dict(pid=proc.pid,ppid=proc.info["ppid"],created_at=proc.info["create_time"],argv=proc.cmdline()))
        except psutil.Error: continue
    return rows


def role_status(cfg, role, rows=None):
    from userid_product.runtime.processes import command,owned
    if rows is None: rows=process_rows()
    info=role_candidate(rows,command(cfg,role,"0"*32),cfg.instance,role)
    running=bool(info and owned(cfg,role,info))
    return dict(info,running=running,state="PROCESS_RUNNING" if running else "NOT_RUNNING",
                failure=None,failure_observed=False,observation="CANONICAL_OS_PROCESS_ONLY")


def same_process(first, second):
    return bool(second.get("running") and all(first.get(k) == second.get(k)
                for k in ("pid", "token", "created_at", "instance_id")))


def require_processing(before, after):
    for role in PROCESSING:
        if (not same_process(before[role], after[role]) or after[role].get("failure") or
            after[role].get("state") not in ("WAITING","RUNNING","RECEIVING","ANALYZING","PROCESS_RUNNING")):
            raise ValueError("COLLECTOR_CHANGED_OR_NOT_HEALTHY")


def snapshot(cfg):
    from userid_product.storage import Database
    from userid_product.analysis import MODEL_VERSION
    db = Database(cfg.secrets()["database"], expected_database=cfg.runtime["database_name"],
                  instance_id=cfg.instance, read_only=True, statement_ms=3000, lock_ms=150)
    try:
        source = db.conn.execute("SELECT next_ns FROM userid.sources WHERE source_scope=%s", (cfg.scope,)).fetchone()
        if not source: raise ValueError("EXISTING_SOURCE_REQUIRED")
        migrations = db.conn.execute("SELECT version,sha256 FROM userid.schema_migrations ORDER BY version").fetchall()
        expected = [(int(p.name[:3]), hashlib.sha256(p.read_bytes()).hexdigest())
                    for p in sorted((cfg.code/"userid_product/migrations").glob("*.sql"))]
        if [(r["version"], r["sha256"]) for r in migrations] != expected:
            raise ValueError("UNCHANGED_PREPARED_SCHEMA_REQUIRED")
        counts = db.conn.execute("""SELECT count(*) AS windows,count(*) FILTER(WHERE dirty_version>acked_version)
            AS pending FROM userid.windows WHERE source_scope=%s""", (cfg.scope,)).fetchone()
        ack = db.conn.execute("SELECT max(analyzed_at_ns) AS at FROM userid.analysis_windows WHERE source_scope=%s AND model_version=%s",
                              (cfg.scope, MODEL_VERSION)).fetchone()["at"]
        return dict(next_ns=str(source["next_ns"]), windows=counts["windows"], pending=counts["pending"],
                    last_analysis_ns=str(ack) if ack is not None else None)
    finally: db.close()


def package_info(root):
    from userid_product.runtime.version import verify
    from userid_product.analysis import MODEL_VERSION
    names = ("requirements-userid.txt", "requirements-userid-web.txt", "requirements-userid-runtime.txt")
    return dict(package=verify(root), model=MODEL_VERSION,
                requirements={n: hashlib.sha256((root/n).read_bytes()).hexdigest() for n in names})


def launch_web(cfg):
    """Canonical detached role; never call the all-role start/stop functions."""
    from userid_product.runtime.processes import command
    current = role_status(cfg, "web")
    if current["running"]: return current
    token = uuid.uuid4().hex
    with (cfg.data/"logs/web.log").open("ab") as log:
        child = subprocess.Popen(command(cfg, "web", token), cwd=cfg.code, stdin=subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT, start_new_session=os.name != "nt",
            creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)|getattr(subprocess, "DETACHED_PROCESS", 0),
            env={**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"})
    until = time.monotonic()+40
    while time.monotonic() < until:
        current = role_status(cfg, "web")
        if current.get("token") == token and current["running"]:
            try:
                if json.loads(http(cfg.body,"/healthz"))["service"]=="userid_web":
                    ready=role_status(cfg,"web")
                    if ready["running"] and ready.get("token")==token:return dict(ready,state="WEB_LISTENING")
            except (HTTPError,URLError,OSError):pass
        if child.poll() is not None and child.returncode!=0: break
        time.sleep(.2)
    raise ValueError("WEB_START_NOT_CONFIRMED")


def control(envelope):
    """Private RPC; only a fresh child interpreter calls this function."""
    root = Path(envelope["root"]).resolve()
    sys.path.insert(0, str(root)); os.chdir(root)
    action = envelope["action"]
    info = package_info(root)
    if info["package"]["source_sha256"] != envelope["sha"]: raise ValueError("PINNED_RUNTIME_REQUIRED")
    if action == "package": return info
    # Static control reads only. Live heartbeat files are never opened by this
    # observer; doing so could block the immutable Windows worker's writer.
    from userid_product.runtime import files, processes, operations
    files.read = processes.read = operations.read = read
    from userid_product.runtime.config import Settings
    cfg = Settings.load(envelope["config"])
    if action == "init-web":
        if cfg.runtime["enabled_roles"] != ["web"] or cfg.body["legacy"] is not None:
            raise ValueError("WEB_ONLY_CONFIGURATION_REQUIRED")
        snapshot(cfg)  # Existing rows/schema only; no migrate/create_source.
        expected = operations.owner(cfg, info["package"])
        prior = read(cfg.data/"owner.json")
        if prior is not None and prior != expected: raise ValueError("WEB_CONTROL_OWNER_MISMATCH")
        if prior is None and cfg.data.exists() and any(cfg.data.iterdir()): raise ValueError("UNOWNED_WEB_CONTROL_DATA")
        cfg.data.mkdir(parents=True, exist_ok=True)
        for name in ("state", "logs", "backups"): (cfg.data/name).mkdir(exist_ok=True)
        if prior is None:
            save(cfg.data/"owner.json", expected)
            save(cfg.data/"desired.json", dict(roles=[], restart_counts={}))
        return dict(status="WEB_CONTROL_READY", source=snapshot(cfg))
    processes.require_prepared(cfg)
    rows=process_rows()
    roles = {r: role_status(cfg, r, rows) for r in processes.ROLES}
    if action == "inspect":
        return dict(**info, config=cfg.body, config_hash=cfg.config_hash, roles=roles,
                    desired=read(cfg.data/"desired.json", {}), source=snapshot(cfg))
    if action == "index":
        from userid_product.web.indexes import prepare
        return prepare(cfg.secrets()["database"], expected_database=cfg.runtime["database_name"],
                       instance_id=cfg.instance, apply=True)
    if action in ("stop-old-web", "restore-old-web"):
        baseline = envelope["baseline"]
        with file_lock(cfg.data/"control.lock"):
            if action == "stop-old-web":
                require_processing(baseline["roles"], roles)
                if roles["supervisor"]["running"] or roles["history"]["running"]:
                    raise ValueError("UNEXPECTED_CONTROLLER_RUNNING")
            original = baseline["desired"]
            removed = dict(original, roles=[r for r in original["roles"] if r != "web"])
            desired = read(cfg.data/"desired.json", {})
            if desired not in (original, removed): raise ValueError("COLLECTOR_DESIRED_STATE_CHANGED")
            if action == "stop-old-web":
                if roles["web"]["running"] and not same_process(baseline["roles"]["web"], roles["web"]):
                    raise ValueError("OLD_WEB_OWNER_CHANGED")
                save(cfg.data/"desired.json", removed)
                if roles["web"]["running"]:
                    save(cfg.data/"state/web.stop.json", dict(token=roles["web"]["token"]))
            else: save(cfg.data/"desired.json", original)
        if action == "restore-old-web": return launch_web(cfg)
    elif action in ("start-web", "stop-web"):
        if cfg.runtime["enabled_roles"] != ["web"]: raise ValueError("WEB_ONLY_CONFIGURATION_REQUIRED")
        with file_lock(cfg.data/"control.lock"):
            desired = read(cfg.data/"desired.json", {})
            if set(desired.get("roles", [])) - {"web"}: raise ValueError("UNEXPECTED_WEB_CONTROL_ROLES")
            save(cfg.data/"desired.json", dict(desired, roles=["web"] if action == "start-web" else []))
            if action == "stop-web" and roles["web"]["running"]:
                save(cfg.data/"state/web.stop.json", dict(token=roles["web"]["token"]))
        if action == "start-web": return launch_web(cfg)
    else: raise ValueError("CONTROL_ACTION_INVALID")
    until = time.monotonic()+40
    while time.monotonic() < until:
        if not role_status(cfg, "web")["running"]: return dict(status="WEB_STOPPED")
        time.sleep(.2)
    raise ValueError("WEB_STOP_PENDING_NO_PID_KILL")


def rpc(root, config, sha, action, *, baseline=None, timeout=60, on_wait=None):
    payload = dict(root=str(root), config=str(config) if config else None, sha=sha, action=action)
    if baseline is not None: payload["baseline"] = baseline
    command = [sys.executable, "-X", "utf8", "-B", str(SCRIPT), "_control"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, encoding="utf-8", cwd=root) as child:
        until, first = time.monotonic()+timeout, True
        try:
            while True:
                try:
                    output, _ = child.communicate(json.dumps(payload) if first else None,
                                                  timeout=max(.01, min(20, until-time.monotonic())))
                    break
                except subprocess.TimeoutExpired:
                    first = False
                    if time.monotonic() >= until: raise ValueError("PRIVATE_CONTROLLER_DEADLINE")
                    if on_wait: on_wait()
        finally:
            if child.poll() is None:
                # Only this owned, short-lived RPC is terminated on timeout.
                # Runtime workers always stop through their token requests.
                child.terminate()
                try: child.wait(5)
                except subprocess.TimeoutExpired: child.kill(); child.wait(5)
    try: value = json.loads(output)
    except ValueError: raise ValueError("PRIVATE_CONTROLLER_REPLY_INVALID") from None
    if child.returncode or value.get("status") == "CONTROL_FAILED":
        raise ControllerFailure(value.get("failure",dict(code="PRIVATE_CONTROLLER_FAILED")))
    return value


def git(command, *, timeout=180, allow_failure=False):
    result = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            encoding="utf-8", errors="replace", timeout=timeout)
    if result.returncode and not allow_failure: raise ValueError("PINNED_RELEASE_GIT_OPERATION_FAILED")
    return result


def stage(root, executable="git"):
    root.mkdir(parents=True, exist_ok=True)
    if not (root/".git").is_dir():
        if any(root.iterdir()): raise ValueError("UNOWNED_RELEASE_DIRECTORY")
        git([executable, "init", str(root)])
        git([executable, "-C", str(root), "remote", "add", "origin", ORIGIN])
    if git([executable, "-C", str(root), "remote", "get-url", "origin"]).stdout.strip() != ORIGIN:
        raise ValueError("RELEASE_REMOTE_MISMATCH")
    head = git([executable, "-C", str(root), "rev-parse", "--verify", "HEAD"], allow_failure=True)
    if head.returncode:
        git([executable, "-C", str(root), "config", "--local", "core.autocrlf", "false"])
        git([executable, "-C", str(root), "config", "--local", "core.eol", "lf"])
        git([executable, "-C", str(root), "fetch", "--depth", "1", "origin", RELEASE])
        git([executable, "-C", str(root), "checkout", "--detach", "FETCH_HEAD"])
    elif head.stdout.strip() != RELEASE: raise ValueError("EXISTING_RELEASE_MISMATCH")
    if git([executable, "-C", str(root), "rev-parse", "HEAD"]).stdout.strip() != RELEASE:
        raise ValueError("RELEASE_COMMIT_MISMATCH")
    if git([executable, "-C", str(root), "status", "--porcelain"]).stdout.strip():
        raise ValueError("RELEASE_HAS_LOCAL_CHANGES")


def paths(current, release=None, state=None):
    code = Path(current["runtime"]["code_root"]).resolve()
    data = Path(current["runtime"]["data_root"]).resolve()
    release = Path(release).resolve() if release else code.parent/("userid-web-"+RELEASE[:7])
    state = Path(state).resolve() if state else data.parent/("viewer-"+RELEASE[:7])
    roots = (code, data, release, state)
    if any(a.is_relative_to(b) or b.is_relative_to(a) for i,a in enumerate(roots) for b in roots[i+1:]):
        raise ValueError("INSTALLATION_PATHS_OVERLAP")
    return code, data, release, state


def validate_baseline(info):
    if set(info["config"]["runtime"]["enabled_roles"]) != {"ingest", "analysis", "web"} or info["config"]["legacy"] is not None:
        raise ValueError("ACCEPTED_THREE_ROLE_PILOT_REQUIRED")
    require_processing(info["roles"], info["roles"])
    for role in ("supervisor", "history"):
        if info["roles"][role]["running"]: raise ValueError("UNEXPECTED_CONTROLLER_RUNNING")
    if set(info["desired"].get("roles", [])) != {"ingest", "analysis", "web"}:
        raise ValueError("EXPECTED_COLLECTOR_DESIRED_STATE_REQUIRED")
    if not info["roles"]["web"]["running"]: raise ValueError("EXPECTED_OLD_WEB_REQUIRED")


def http(config, path, *, expected=True):
    host = config["bind_host"]
    host = "127.0.0.1" if host == "0.0.0.0" else host
    if ":" in host: host = "["+host+"]"
    private = read(config["secrets_file"])
    auth = private.get("web_auth")
    headers = {}
    if auth:
        headers["Authorization"] = "Basic "+base64.b64encode((auth["username"]+":"+auth["password"]).encode()).decode()
    url = "http://"+host+":5022"+path
    with build_opener(ProxyHandler({})).open(Request(url, headers=headers), timeout=6) as response:
        body = response.read(4_194_305)
        if response.status != 200 or len(body) > 4_194_304 or expected and response.headers.get("X-P24-Instance") != config["runtime"]["instance_id"]:
            raise ValueError("WEB_INSTANCE_NOT_VERIFIED")
        return body


def verify_pages(config, *, familiar):
    result = {}
    for path in ("/", "/users", "/cases", "/signals", "/readiness", "/api/v1/status") if familiar else ("/readiness",):
        for attempt in range(3):
            try: body = http(config, path); break
            except (HTTPError,URLError) as exc:
                if attempt==2 or isinstance(exc,HTTPError) and exc.code!=503: raise
                progress("WAITING_FOR_WEB_READ", path=path, attempt=attempt+1)
                time.sleep(1)
        if path == "/" and 'aria-label="جست‌وجوی رفتارها"'.encode() not in body:
            raise ValueError("FAMILIAR_UI_NOT_VERIFIED")
        if path == "/api/v1/status" and json.loads(body)["source_scope"] != config["runtime"]["source_scope"]:
            raise ValueError("WEB_SOURCE_NOT_VERIFIED")
        result[path] = 200
    return result


def legacy_health():
    try:
        with build_opener(ProxyHandler({})).open("http://127.0.0.1:5021/healthz", timeout=3) as r:
            body = json.loads(r.read(16384))
        return {k: body.get(k) for k in ("status", "build", "service")}
    except Exception: return dict(status="NOT_OBSERVED")


def progress(phase, **data):
    print(json.dumps(dict(status="USERID_WEB_INSTALL_PROGRESS", phase=phase, **data)), flush=True)


def install(current_config, *, release=None, state=None, apply=False, rollback=False, observe_seconds=45, git_executable="git"):
    config_path = Path(current_config).resolve()
    current = read(config_path)
    if not isinstance(current, dict): raise ValueError("CURRENT_CONFIGURATION_REQUIRED")
    old_code, old_data, new_code, state = paths(current, release, state)
    new_config = state/"private/deployment.json"
    journal_path = state/"private/Web_Switch.local.json"
    report_path = state/"setup/Web_Install_Result.json"
    journal = read(journal_path)
    old = rpc(old_code, config_path, OLD_SHA, "inspect")
    if not apply:
        return dict(status="USERID_WEB_INSTALL_PLAN", release_commit=RELEASE, new_code_root=str(new_code),
                    web_control_root=str(state), operation="rollback-web" if rollback else "install-web",
                    old_workers_changed=False, database_rows_changed=False, tasks_changed=False)
    state.mkdir(parents=True, exist_ok=True)
    with file_lock(state/"install.lock"):
        (state/"private").mkdir(exist_ok=True, mode=0o700)
        (state/"setup").mkdir(exist_ok=True)
        result = dict(status="USERID_WEB_INSTALL_NOT_COMPLETE", release_commit=RELEASE, report=str(report_path),
                      release_root=str(new_code), web_config=str(new_config), collection_config=str(config_path),
                      current_config_changed=False, processing_stop_requested=False, tasks_changed=False,
                      data_reset=False, cutover_of_legacy_site=False, private_contents_printed=False)
        switch_started = False
        try:
            if journal:
                if (journal.get("format") != FORMAT or journal.get("release") != RELEASE or
                    journal.get("current_config") != str(config_path) or journal.get("new_code") != str(new_code) or
                    journal.get("original_config") != current): raise ValueError("WEB_SWITCH_JOURNAL_MISMATCH")
                baseline = journal["baseline"]
                require_processing(baseline["roles"], old["roles"])
                removed = dict(baseline["desired"], roles=[r for r in baseline["desired"]["roles"] if r != "web"])
                if old["desired"] not in (baseline["desired"], removed): raise ValueError("COLLECTOR_DESIRED_STATE_CHANGED")
                if old["roles"]["web"]["running"] and not same_process(baseline["roles"]["web"], old["roles"]["web"]):
                    raise ValueError("OLD_WEB_OWNER_CHANGED")
            else:
                if rollback: raise ValueError("OWNED_WEB_SWITCH_JOURNAL_REQUIRED")
                validate_baseline(old)
                baseline = old
            progress("CHECKOUT_PINNED_WEB_RELEASE")
            stage(new_code, git_executable)
            package = rpc(new_code, None, WEB_SHA, "package")
            if package["model"] != old["model"] or package["requirements"] != old["requirements"]:
                raise ValueError("UNCHANGED_MODEL_AND_DEPENDENCIES_REQUIRED")
            body = deepcopy(current)
            body["runtime"].update(code_root=str(new_code), data_root=str(state/"data"), enabled_roles=["web"])
            if read(new_config, body) != body: raise ValueError("WEB_CONFIGURATION_ALREADY_DIFFERS")
            if journal is None:
                journal = dict(format=FORMAT, release=RELEASE, current_config=str(config_path), original_config=current,
                               new_code=str(new_code), baseline=baseline, original_legacy_health=legacy_health(), phase="PREPARED")
                save(journal_path, journal)
            save(new_config, body)
            rpc(new_code, new_config, WEB_SHA, "init-web")
            if rollback:
                switch_started = True
                rpc(new_code, new_config, WEB_SHA, "stop-web")
                restored = rpc(old_code, config_path, OLD_SHA, "restore-old-web", baseline=baseline)
                verify_pages(current, familiar=False)
                baseline["roles"]["web"] = restored
                journal["phase"] = "ROLLED_BACK"; save(journal_path, journal)
                result.update(status="USERID_PREVIOUS_WEB_RESTORED", web_pid=restored["pid"])
            else:
                progress("PREPARING_CONCURRENT_IP_INDEX")
                def index_wait():
                    observed=rpc(old_code, config_path, OLD_SHA, "inspect")
                    require_processing(baseline["roles"], observed["roles"])
                    progress("CONCURRENT_IP_INDEX_RUNNING", processing_pids_preserved=True)
                index = rpc(new_code, new_config, WEB_SHA, "index", timeout=1830, on_wait=index_wait)
                progress("SWITCHING_WEB_ONLY")
                journal["phase"] = "SWITCH_STARTED"; save(journal_path, journal)
                switch_started = True
                rpc(old_code, config_path, OLD_SHA, "stop-old-web", baseline=baseline)
                journal["phase"] = "OLD_WEB_STOPPED"; save(journal_path, journal)
                progress("OLD_WEB_STOPPED")
                started = rpc(new_code, new_config, WEB_SHA, "start-web")
                journal["phase"] = "NEW_WEB_STARTED"; save(journal_path, journal)
                pages = verify_pages(body, familiar=True)
                progress("FAMILIAR_WEB_ONLINE", local_url="http://127.0.0.1:5022/", web_pid=started["pid"])
                until = time.monotonic()+observe_seconds
                while time.monotonic() < until:
                    observed = rpc(old_code, config_path, OLD_SHA, "inspect")
                    require_processing(baseline["roles"], observed["roles"])
                    time.sleep(min(3, max(0, until-time.monotonic())))
                pages.update(verify_pages(body, familiar=True))
                journal["phase"] = "ONLINE"; save(journal_path, journal)
                result.update(status="USERID_FAMILIAR_WEB_ONLINE", runtime=package["package"], web_pid=started["pid"],
                              pages=pages, ip_index=index, local_url="http://127.0.0.1:5022/",
                              login_unchanged=True, auto_stop_at_deadline=False)
            after = rpc(old_code, config_path, OLD_SHA, "inspect")
            require_processing(baseline["roles"], after["roles"])
            if int(after["source"]["next_ns"]) < max(int(baseline["source"]["next_ns"]),int(old["source"]["next_ns"])):
                raise ValueError("SOURCE_CURSOR_MOVED_BACKWARDS")
            if read(config_path) != current: raise ValueError("CURRENT_CONFIGURATION_CHANGED_EXTERNALLY")
            old_health, new_health = journal["original_legacy_health"], legacy_health()
            if old_health.get("status") == "ok" and old_health != new_health:
                raise ValueError("LEGACY_HEALTH_CHANGED")
            result.update(processing_pids_preserved=True, source_cursor_rewound=False,
                          source_before=old["source"], source_after=after["source"],
                          source_advanced=int(after["source"]["next_ns"])>int(old["source"]["next_ns"]),
                          processing={r:{k:after["roles"][r].get(k) for k in ("pid","state","running","failure","failure_observed","observation")} for r in PROCESSING},
                          old_site=new_health)
        except BaseException as exc:
            result["failure"] = failure(exc)
            if switch_started:
                try:
                    rpc(new_code, new_config, WEB_SHA, "stop-web")
                    restored = rpc(old_code, config_path, OLD_SHA, "restore-old-web", baseline=baseline)
                    verify_pages(current, familiar=False)
                    result["old_userid_web_restored"] = True
                    result["restored_web_pid"] = restored["pid"]
                    baseline["roles"]["web"] = restored
                    journal["phase"] = "ROLLED_BACK_AFTER_FAILURE"; save(journal_path, journal)
                except BaseException as recovery:
                    result["old_userid_web_restored"] = False
                    result["rollback_failure"] = failure(recovery)
            else: result["web_switch_attempted"] = False
            result["status"] = "USERID_WEB_INSTALL_NOT_COMPLETE"
            try:
                final = rpc(old_code, config_path, OLD_SHA, "inspect")
                result["processing"]={r:{k:final["roles"][r].get(k) for k in ("pid","state","running","failure","failure_observed","observation")} for r in PROCESSING}
                result["processing_pids_preserved"]=all(same_process(old["roles"][r],final["roles"][r]) for r in PROCESSING)
                result["source_after"]=final["source"]
            except Exception: result["processing_observation"]="UNAVAILABLE"
        save(report_path, result)
        return result


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv == ["_control"]:
        try: result, code = control(json.load(sys.stdin)), 0
        except BaseException as exc: result, code = dict(status="CONTROL_FAILED", failure=failure(exc)), 2
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return code
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current-config", required=True)
    parser.add_argument("--release-root")
    parser.add_argument("--state-root")
    parser.add_argument("--git", default="git")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--rollback", action="store_true")
    parser.add_argument("--observe-seconds", type=int, default=45)
    args = parser.parse_args(argv)
    try:
        if not 0 <= args.observe_seconds <= 600: raise ValueError("OBSERVATION_RANGE_INVALID")
        result = install(args.current_config, release=args.release_root, state=args.state_root, apply=args.apply,
                         rollback=args.rollback, observe_seconds=args.observe_seconds, git_executable=args.git)
    except BaseException as exc: result = dict(status="USERID_WEB_INSTALL_NOT_COMPLETE", failure=failure(exc))
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    return 2 if result["status"] == "USERID_WEB_INSTALL_NOT_COMPLETE" else 0


if __name__ == "__main__": raise SystemExit(main())
