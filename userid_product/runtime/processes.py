"""Token and process-creation-time ownership; database advisory role leases."""
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

import psutil
from userid_product.storage import Database
from userid_product.storage.database import lock_key
from . import RuntimeErrorCode
from .files import read, save, lock
from .version import verify

ROLES = ("ingest", "analysis", "web", "history", "supervisor")
_children = []


def command(cfg, role, token):
    if role not in ROLES:
        raise RuntimeErrorCode("ROLE_INVALID")
    return [cfg.body["python_executable"], "-X", "utf8", "-B", "-m", "userid_product.runtime",
            "run", "--config", str(cfg.path), "--role", role, "--token", token]


def owned(cfg, role, info):
    try:
        if not isinstance(info, dict) or info.get("instance_id") != cfg.instance:
            return False
        p = psutil.Process(info["pid"])
        expected = command(cfg, role, info["token"])[1:]
        actual = p.cmdline()
        return (abs(p.create_time() - info["created_at"]) < .01 and
                p.status() != psutil.STATUS_ZOMBIE and actual[1:] == expected)
    except (KeyError, ValueError, psutil.Error):
        return False


def status(cfg):
    result = {}
    for role in ROLES:
        info = read(cfg.data / "state" / (role + ".json"), {}) or {}
        result[role] = dict(info, running=owned(cfg, role, info),
                            heartbeat_age_seconds=(time.time_ns() - info.get("heartbeat_ns", 0)) / 1e9)
    return result


def require_prepared(cfg):
    from .operations import owner
    package = verify(cfg.code)
    marker = read(cfg.data / "owner.json")
    if marker != owner(cfg, package):
        raise RuntimeErrorCode("PREPARE_REQUIRED_OR_CONFIG_CHANGED")
    return package


class Lease:
    def __init__(self, cfg, role, token):
        package = require_prepared(cfg)
        if role not in cfg.runtime["enabled_roles"] or not isinstance(token, str) or len(token) != 32:
            raise RuntimeErrorCode("ROLE_NOT_ENABLED")
        self.cfg, self.role, self.token = cfg, role, token
        self.stop = threading.Event()
        self.mutex = threading.RLock()
        secrets = cfg.secrets()
        self.db = Database(secrets["database"], expected_database=cfg.runtime["database_name"],
                           instance_id=cfg.instance, read_only=False,
                           statement_ms=10000 if role=='web' else 3000,
                           lock_ms=5000 if role=='web' else 500)
        key = lock_key("userid:runtime:" + cfg.instance + ":" + cfg.scope + ":" + role)
        if not self.db.conn.execute("SELECT pg_try_advisory_lock(%s) AS held", (key,)).fetchone()["held"]:
            self.db.close()
            raise RuntimeErrorCode("ROLE_ALREADY_LEASED")
        p = psutil.Process()
        self.info = dict(instance_id=cfg.instance, role=role, token=token, pid=os.getpid(),
                         created_at=p.create_time(), build=package["build"], package=package["source_sha256"],
                         state="STARTING", heartbeat_ns=time.time_ns(), failure=None)
        self.update()
        self.thread = threading.Thread(target=self.monitor, daemon=True)
        self.thread.start()

    def update(self, **values):
        with self.mutex:
            self.info.update(values, heartbeat_ns=time.time_ns())
            save(self.cfg.data / "state" / (self.role + ".json"), self.info)

    def monitor(self):
        try:
            while not self.stop.wait(1):
                request = read(self.cfg.data / "state" / (self.role + ".stop.json"), {})
                desired = read(self.cfg.data / "desired.json", {})
                if request.get("token") == self.token or self.role not in desired.get("roles", []):
                    self.stop.set()
                    break
                self.db.conn.execute("SELECT 1")
                self.update()
        except Exception:
            self.info["failure"] = "LEASE_MONITOR_FAILED"
            self.stop.set()

    def close(self, *, state="STOPPED", failure=None):
        self.stop.set()
        self.thread.join(5)
        self.update(state=state, failure=failure or self.info.get("failure"))
        self.db.close()


def _launch(cfg, role):
    for child in _children[:]:
        if child.poll() is not None:
            child.wait()
            _children.remove(child)
    if role == "history" and read(cfg.data / "history.json", {}).get("complete"):
        return
    token = uuid.uuid4().hex
    with (cfg.data / "logs" / (role + ".log")).open("ab") as output:
        child = subprocess.Popen(command(cfg, role, token), cwd=cfg.code, stdin=subprocess.DEVNULL,
                         stdout=output, stderr=subprocess.STDOUT,
                         creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                         start_new_session=os.name != "nt",
                         env={**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"})
        _children.append(child)


def start(cfg, *, timeout=35):
    require_prepared(cfg)
    if cfg.body["legacy"] is not None:
        from .legacy import require_frozen
        require_frozen(cfg)
    with lock(cfg.data / "control.lock"):
        before = status(cfg)
        if any(v["running"] and v.get("package") != verify(cfg.code)["source_sha256"] for v in before.values()):
            raise RuntimeErrorCode("RUNNING_PACKAGE_MISMATCH_STOP_FIRST")
        desired = read(cfg.data / "desired.json", {})
        desired.update(roles=cfg.runtime["enabled_roles"], restart_counts={}, generation=uuid.uuid4().hex)
        save(cfg.data / "desired.json", desired)
        for role, info in before.items():
            if not info["running"] and info.get("state") == "BLOCKED":
                (cfg.data / "state" / (role + ".json")).unlink(missing_ok=True)
        initial = ["supervisor"] if "supervisor" in desired["roles"] else desired["roles"]
        for role in initial:
            if not before[role]["running"]:
                _launch(cfg, role)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        now = status(cfg)
        ready = {"RUNNING", "SUPERVISING", "WEB_LISTENING", "COMPLETE", "IDLE", "WAITING", "RECEIVING", "ANALYZING"}
        if all((now[r]["running"] and now[r].get("state") in ready) or
               r == "history" and read(cfg.data / "history.json", {}).get("complete")
               for r in cfg.runtime["enabled_roles"]):
            return dict(status="STARTED", roles=now)
        if any(v.get("state") == "BLOCKED" and not v["running"] for r, v in now.items()
               if r in cfg.runtime["enabled_roles"]):
            stop(cfg, timeout=timeout)
            raise RuntimeErrorCode("WORKER_START_BLOCKED")
        time.sleep(.2)
    stop(cfg, timeout=timeout)
    raise RuntimeErrorCode("START_NOT_CONFIRMED")


def stop(cfg, *, timeout=45):
    marker = read(cfg.data / "owner.json", {})
    identity = dict(instance_id=cfg.instance, database=cfg.runtime["database_name"],
                    source_scope=cfg.scope, code_root=str(cfg.code), data_root=str(cfg.data))
    if any(marker.get(k) != v for k, v in identity.items()):
        raise RuntimeErrorCode("STOP_INSTALLATION_OWNER_MISMATCH")
    with lock(cfg.data / "control.lock"):
        desired = read(cfg.data / "desired.json", {})
        desired["roles"] = []
        save(cfg.data / "desired.json", desired)
        before = status(cfg)
        for role, info in before.items():
            if info["running"]:
                save(cfg.data / "state" / (role + ".stop.json"), dict(token=info["token"]))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        now = status(cfg)
        if any(v["running"] and v.get("token") != before[r].get("token") for r, v in now.items()):
            raise RuntimeErrorCode("STOP_OWNER_REPLACED")
        if not any(v["running"] for v in now.values()):
            for child in _children[:]:
                if child.poll() is not None:
                    child.wait()
                    _children.remove(child)
            return dict(status="STOPPED", roles=now)
        time.sleep(.2)
    raise RuntimeErrorCode("STOP_PENDING_NO_BLIND_PID_KILL")


def supervise(lease):
    cfg = lease.cfg
    lease.update(state="SUPERVISING")
    while not lease.stop.is_set():
        try:
            reconcile(lease)
        except RuntimeErrorCode as exc:
            if str(exc) != "CONTROLLER_BUSY":
                raise
        lease.stop.wait(2)


def reconcile(lease):
    cfg = lease.cfg
    with lock(cfg.data / "control.lock"):
        desired = read(cfg.data / "desired.json", {})
        current = status(cfg)
        counts = desired.setdefault("restart_counts", {})
        for role in desired.get("roles", []):
            if role == "supervisor" or current[role]["running"]:
                continue
            if role == "history" and read(cfg.data / "history.json", {}).get("complete"):
                continue
            if current[role].get("state") == "BLOCKED" or counts.get(role, 0) >= 3:
                lease.update(blocked_role=role)
                continue
            counts[role] = counts.get(role, 0) + 1
            _launch(cfg, role)
        save(cfg.data / "desired.json", desired)
