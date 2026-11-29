"""Snapshot-consistent pg_dump and verified restore to a new database only."""
import hashlib
import os
from pathlib import Path
import subprocess
import time

from userid_product.storage import Database
from userid_product.storage.database import create_database, database_name
from . import RuntimeErrorCode
from .files import read, save
from .version import verify


def fingerprint(conn, schema="userid"):
    from psycopg import sql
    tables = [r["table_name"] for r in conn.execute("""SELECT table_name FROM information_schema.tables
        WHERE table_schema=%s AND table_type='BASE TABLE' ORDER BY table_name""", (schema,))]
    if not tables:
        raise RuntimeErrorCode("BACKUP_SCHEMA_EMPTY")
    result = hashlib.sha256()
    counts = {}
    for table in tables:
        result.update(table.encode())
        count = conn.execute(sql.SQL("SELECT count(*) AS n FROM {}.{}").format(
            sql.Identifier(schema), sql.Identifier(table))).fetchone()["n"]
        counts[table] = count
        query = sql.SQL("COPY (SELECT row_to_json(t)::text FROM {}.{} t ORDER BY row_to_json(t)::text) TO STDOUT").format(
            sql.Identifier(schema), sql.Identifier(table))
        with conn.cursor().copy(query) as stream:
            for block in stream:
                result.update(block)
    sequences = sequence_state(conn, schema)
    for name, state in sequences.items():
        result.update(json_bytes([name, state]))
    return dict(sha256=result.hexdigest(), tables=counts, sequences=sequences)


def sequence_state(conn, schema):
    from psycopg import sql
    sequences = {}
    for row in conn.execute("SELECT sequencename FROM pg_sequences WHERE schemaname=%s ORDER BY sequencename", (schema,)):
        name = row["sequencename"]
        state = conn.execute(sql.SQL("SELECT last_value,is_called FROM {}.{}").format(
            sql.Identifier(schema), sql.Identifier(name))).fetchone()
        sequences[name] = dict(state)
    return sequences


def json_bytes(value):
    import json
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def pg_environment(connection):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    names = {"host": "PGHOST", "port": "PGPORT", "user": "PGUSER", "password": "PGPASSWORD",
             "dbname": "PGDATABASE", "sslmode": "PGSSLMODE", "sslrootcert": "PGSSLROOTCERT"}
    if set(connection) - set(names) - {"connect_timeout"}:
        raise RuntimeErrorCode("BACKUP_CONNECTION_OPTION_UNSUPPORTED")
    env.update({names[k]: str(v) for k, v in connection.items() if k in names})
    env["PGCONNECT_TIMEOUT"] = "10"
    return env


def execute(binary, arguments, connection, *, timeout=3600):
    if not Path(binary).is_absolute() or not Path(binary).is_file():
        raise RuntimeErrorCode("EXPLICIT_POSTGRESQL_BINARY_REQUIRED")
    result = subprocess.run([str(binary), *arguments], env=pg_environment(connection),
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, timeout=timeout)
    if result.returncode:
        raise RuntimeErrorCode("POSTGRESQL_BACKUP_TOOL_FAILED")


def backup(cfg, pg_bin, *, apply=False):
    if not apply:
        return dict(status="PLAN_ONLY", operation="backup", database=cfg.runtime["database_name"],
                    snapshot="REPEATABLE_READ_EXPORTED", credentials_in_backup=False)
    from .processes import require_prepared
    require_prepared(cfg)
    root = cfg.data / "backups" / ("snapshot-" + str(time.time_ns()))
    root.mkdir(mode=0o700)
    archive = root / "database.dump"
    temporary = root / "database.dump.partial"
    connection = cfg.secrets()["database"]
    db = Database(connection, expected_database=cfg.runtime["database_name"],
                  instance_id=cfg.instance, read_only=True)
    try:
        with db.conn.transaction():
            db.conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            snapshot = db.conn.execute("SELECT pg_export_snapshot() AS id").fetchone()["id"]
            contents = fingerprint(db.conn)
            execute(Path(pg_bin) / ("pg_dump.exe" if os.name == "nt" else "pg_dump"),
                    ["--format=custom", "--no-owner", "--no-acl", "--schema=userid",
                     "--snapshot=" + snapshot, "--file=" + str(temporary)], connection)
            # Sequences are not MVCC data. An exported snapshot alone cannot
            # pin nextval(); a moving sequence must not get a matching receipt.
            if sequence_state(db.conn, "userid") != contents["sequences"]:
                raise RuntimeErrorCode("BACKUP_SEQUENCE_ADVANCED_RETRY_WHEN_QUIET")
        os.replace(temporary, archive)
        receipt = dict(version="userid-backup-1", instance_id=cfg.instance,
                       database=cfg.runtime["database_name"], source_scope=cfg.scope,
                       dump_sha256=file_hash(archive), contents=contents, package=verify(cfg.code),
                       restored_and_verified=False)
        save(root / "receipt.json", receipt)
        return dict(status="BACKUP_CREATED_RESTORE_NOT_YET_VERIFIED", receipt=str(root / "receipt.json"))
    finally:
        db.close()
        if temporary.exists():
            temporary.unlink()


def file_hash(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as stream:
        while data := stream.read(1_048_576):
            result.update(data)
    return result.hexdigest()


def restore(cfg, receipt_path, target, pg_bin, *, apply=False):
    database_name(target)
    if target == cfg.runtime["database_name"] or cfg.body["legacy"] and target == cfg.body["legacy"]["database_name"]:
        raise RuntimeErrorCode("RESTORE_REQUIRES_DIFFERENT_NEW_DATABASE")
    path = Path(receipt_path).resolve()
    r = read(path)
    if (not isinstance(r, dict) or r.get("version") != "userid-backup-1" or
            r.get("instance_id") != cfg.instance or r.get("source_scope") != cfg.scope or
            file_hash(path.parent / "database.dump") != r.get("dump_sha256")):
        raise RuntimeErrorCode("BACKUP_RECEIPT_OR_HASH_INVALID")
    if not apply:
        return dict(status="PLAN_ONLY", operation="restore", target=target, replace_existing=False)
    private = cfg.secrets()
    create_database(private.get("maintenance"), target)  # Existing targets are always rejected.
    connection = dict(private["database"], dbname=target)
    execute(Path(pg_bin) / ("pg_restore.exe" if os.name == "nt" else "pg_restore"),
            ["--exit-on-error", "--single-transaction", "--no-owner", "--no-acl",
             "--dbname=" + target, str(path.parent / "database.dump")], connection)
    db = Database(connection, expected_database=target, instance_id=cfg.instance, read_only=True)
    try:
        with db.conn.transaction():
            db.conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            contents = fingerprint(db.conn)
    finally:
        db.close()
    if contents != r["contents"]:
        raise RuntimeErrorCode("RESTORE_CONTENT_MISMATCH")
    verified = dict(status="RESTORE_VERIFIED", target=target, instance_id=cfg.instance,
                    original_database_unchanged=True, contents=contents, dump_sha256=r["dump_sha256"])
    save(path.parent / ("restore-" + target + ".json"), verified)
    return verified


def legacy_backup(cfg, pg_bin, *, apply=False):
    from .archive import connect
    if not apply:
        return dict(status="PLAN_ONLY", operation="legacy-backup", credentials_in_backup=False)
    if read(cfg.data / "legacy-frozen.json", {}).get("instance_id") != cfg.instance:
        raise RuntimeErrorCode("LEGACY_FREEZE_REQUIRED")
    root = cfg.data / "backups" / ("legacy-" + str(time.time_ns()))
    root.mkdir(mode=0o700)
    temporary, archive = root / "database.dump.partial", root / "database.dump"
    legacy = cfg.body["legacy"]
    conn = connect(cfg)
    try:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            snapshot = conn.execute("SELECT pg_export_snapshot() AS id").fetchone()["id"]
            contents = {s: fingerprint(conn, s) for s in (legacy["source_schema"], legacy["ad_schema"])}
            execute(Path(pg_bin) / ("pg_dump.exe" if os.name == "nt" else "pg_dump"),
                    ["--format=custom", "--no-owner", "--no-acl", "--schema=" + legacy["source_schema"],
                     "--schema=" + legacy["ad_schema"], "--snapshot=" + snapshot, "--file=" + str(temporary)],
                    cfg.secrets()["legacy_database"])
            if any(sequence_state(conn, s) != value["sequences"] for s, value in contents.items()):
                raise RuntimeErrorCode("BACKUP_SEQUENCE_ADVANCED_RETRY_WHEN_QUIET")
        os.replace(temporary, archive)
        result = dict(version="userid-legacy-backup-1", instance_id=cfg.instance,
                      config_hash=cfg.config_hash, contents=contents, dump_sha256=file_hash(archive))
        save(root / "receipt.json", result)
        return dict(status="LEGACY_BACKUP_CREATED_RESTORE_PENDING", receipt=str(root / "receipt.json"))
    finally:
        conn.close()
        temporary.unlink(missing_ok=True)


def legacy_restore(cfg, receipt_path, target, pg_bin, *, apply=False):
    from .archive import connect
    database_name(target)
    legacy = cfg.body["legacy"]
    if target in (cfg.runtime["database_name"], legacy["database_name"]):
        raise RuntimeErrorCode("RESTORE_REQUIRES_DIFFERENT_NEW_DATABASE")
    path = Path(receipt_path).resolve()
    r = read(path)
    if (not r or r.get("version") != "userid-legacy-backup-1" or r.get("instance_id") != cfg.instance
            or r.get("config_hash") != cfg.config_hash or file_hash(path.parent / "database.dump") != r.get("dump_sha256")):
        raise RuntimeErrorCode("BACKUP_RECEIPT_OR_HASH_INVALID")
    if not apply:
        return dict(status="PLAN_ONLY", operation="legacy-restore", target=target, replace_existing=False)
    private = cfg.secrets()
    create_database(private.get("maintenance"), target)
    connection = dict(private["maintenance"], dbname=target)
    execute(Path(pg_bin) / ("pg_restore.exe" if os.name == "nt" else "pg_restore"),
            ["--exit-on-error", "--single-transaction", "--no-owner", "--no-acl", "--dbname=" + target,
             str(path.parent / "database.dump")], connection)
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(**connection, autocommit=True, row_factory=dict_row) as restored:
        contents = {s: fingerprint(restored, s) for s in r["contents"]}
    original = connect(cfg)
    try:
        current = {s: fingerprint(original, s) for s in r["contents"]}
    finally:
        original.close()
    if contents != r["contents"] or current != contents:
        raise RuntimeErrorCode("LEGACY_RESTORE_OR_PRESERVATION_MISMATCH")
    frozen = read(cfg.data / "legacy-frozen.json", {})
    if frozen.get("config_hash") != cfg.config_hash:
        raise RuntimeErrorCode("LEGACY_FREEZE_REQUIRED")
    frozen.update(final_backup_restore="VERIFIED", backup_dump_sha256=r["dump_sha256"],
                  restore_database=target)
    save(cfg.data / "legacy-frozen.json", frozen)
    result = dict(status="LEGACY_RESTORE_AND_PRESERVATION_VERIFIED", target=target, contents=contents)
    save(path.parent / ("restore-" + target + ".json"), result)
    return result
