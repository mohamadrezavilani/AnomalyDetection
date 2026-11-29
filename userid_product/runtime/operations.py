"""Explicit preparation and read-only probes, without legacy config discovery."""
from pathlib import Path
import socket
import time

from userid_product.storage import Database, Repository
from userid_product.storage.database import create_database
from . import RuntimeErrorCode
from .config import sha
from .files import read, save, lock
from .processes import status
from .version import verify
from .workers import database, available_end


def owner(cfg, package):
    private = cfg.secrets()
    return dict(instance_id=cfg.instance, database=cfg.runtime["database_name"],
                source_scope=cfg.scope, code_root=str(cfg.code), data_root=str(cfg.data),
                config_hash=cfg.config_hash, source_sha256=package["source_sha256"],
                endpoints_hash=sha([[private["database"].get(k) for k in ("host", "port", "dbname")],
                                    [private["elasticsearch"].get(k) for k in ("host", "index_pattern")]]))


def prepare(cfg, *, apply=False, create=False):
    package = verify(cfg.code)
    expected = owner(cfg, package)
    if not apply:
        return dict(status="PLAN_ONLY", operation="prepare", build=package,
                    create_database=create, database=cfg.runtime["database_name"],
                    source_start_ns=cfg.body["source_start_ns"], port=5022,
                    legacy_action="NONE", data_reset=False)
    cfg.data.mkdir(parents=True, exist_ok=True, mode=0o700)
    with lock(cfg.data / "prepare.lock"):
        prior = read(cfg.data / "owner.json")
        if prior and any(prior.get(k) != expected[k] for k in (
                "instance_id", "database", "source_scope", "code_root", "data_root", "endpoints_hash")):
            raise RuntimeErrorCode("INSTALLATION_OWNER_MISMATCH")
        if any(v["running"] for v in status(cfg).values()):
            raise RuntimeErrorCode("STOP_INSTALLATION_BEFORE_PREPARE")
        if not prior and any((cfg.data / name).exists() for name in ("state", "logs", "ingest.json", "history.json", "desired.json")):
            raise RuntimeErrorCode("UNOWNED_RUNTIME_DATA")
        private = cfg.secrets()
        if create:
            create_database(private.get("maintenance"), cfg.runtime["database_name"])
        db = Database(private["database"], expected_database=cfg.runtime["database_name"],
                      instance_id=cfg.instance, bootstrap=True)
        try:
            migrations = db.migrate()
            repository = Repository(db)
            repository.create_source(cfg.scope, cfg.body["source_start_ns"],
                pending_wait_windows=cfg.runtime["pending_wait_windows"],
                overlap_windows=cfg.runtime["overlap_windows"])
        finally:
            db.close()
        for name in ("state", "logs", "backups"):
            (cfg.data / name).mkdir(exist_ok=True, mode=0o700)
        history = cfg.body["history"]
        if history is not None and read(cfg.data / "history.json", {}).get("job") != history:
            save(cfg.data / "history.json", dict(job=history, next_ns=history["start_ns"], attempts=0, complete=False))
        save(cfg.data / "owner.json", expected)
        if not (cfg.data / "desired.json").exists():
            save(cfg.data / "desired.json", dict(roles=[], restart_counts={}))
    return dict(status="PREPARED", build=package, migrations=migrations, legacy_action="NONE", data_reset=False)


def probe(cfg):
    package = verify(cfg.code)
    roles = status(cfg)
    db = database(cfg, readonly=True)
    try:
        repository = Repository(db)
        source = repository.source_status(cfg.scope)
        row = db.conn.execute("""SELECT count(*) AS windows,
            count(*) FILTER(WHERE dirty_version>acked_version) AS pending
            FROM userid.windows WHERE source_scope=%s""", (cfg.scope,)).fetchone()
        migrations = [r["version"] for r in db.conn.execute("SELECT version FROM userid.schema_migrations ORDER BY version")]
    finally:
        db.close()
    return dict(status="OBSERVED_READ_ONLY", package=package, source=source, windows=row["windows"],
                analysis_pending_windows=row["pending"], migrations=migrations,
                source_backlog_windows=max(0, (available_end(cfg)-int(source["next_ns"])) // 300_000_000_000),
                roles={r: {k: v for k, v in item.items() if k != "token"} for r, item in roles.items()})


def check_port(host, port):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    with socket.socket(family) as sock:
        try:
            sock.bind((host, port))
        except OSError:
            raise RuntimeErrorCode("PORT_ALREADY_BOUND") from None


def retry_source(cfg, *, apply=False):
    if not apply:
        return dict(status="PLAN_ONLY", operation="retry-source", automatic_retry=False)
    from .processes import require_prepared
    require_prepared(cfg)
    with lock(cfg.data / "control.lock"):
        if any(status(cfg)[r]["running"] for r in ("ingest", "history", "supervisor")):
            raise RuntimeErrorCode("STOP_SOURCE_AND_SUPERVISOR_BEFORE_RETRY")
        changed = []
        for name in ("ingest.json", "history.json"):
            path = cfg.data/name
            state = read(path)
            if state is None:
                continue
            if name == "ingest.json" and state.get("jobs"):
                state["jobs"][0]["attempts"] = 0
            elif name == "history.json" and not state.get("complete"):
                state["attempts"] = 0
            else:
                continue
            state["manual_retry_episodes"] = state.get("manual_retry_episodes", 0)+1
            state["manual_retry_ns"] = str(time.time_ns())
            save(path, state)
            changed.append(name)
        return dict(status="EXPLICIT_RETRY_BUDGET_RESET", changed=changed, cursor_rewound=False)
