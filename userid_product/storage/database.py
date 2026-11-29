"""Fail-closed expected-database/instance guard and transactional migrations."""
from __future__ import annotations

import hashlib
from pathlib import Path
import re
import time

from contracts.userid import CONTRACT_VERSION, FEATURE_VERSION, IDENTITY_POLICY_VERSION
from . import STORAGE_VERSION, StorageError

DATABASE = re.compile(r"p24_userid_[a-z0-9_]{1,40}")
INSTANCE = re.compile(r"[a-z0-9][a-z0-9-]{0,47}")
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"


def database_name(value):
    if not isinstance(value, str) or not DATABASE.fullmatch(value):
        raise StorageError("USERID_DATABASE_NAME_REQUIRED")
    return value


def lock_key(value):
    return int.from_bytes(hashlib.sha256(value.encode("utf-8")).digest()[:8], "big", signed=True)


class Database:
    def __init__(self, config, *, expected_database, instance_id, bootstrap=False,
                 read_only=False, connect_timeout=10, statement_ms=60000, lock_ms=10000):
        database_name(expected_database)
        if not isinstance(config, dict) or config.get("dbname") != expected_database:
            raise StorageError("EXPECTED_DATABASE_CONFIG_MISMATCH")
        if not isinstance(instance_id, str) or not INSTANCE.fullmatch(instance_id):
            raise StorageError("INSTANCE_ID_INVALID")
        allowed = {"dbname", "host", "port", "user", "password", "sslmode", "sslrootcert", "connect_timeout"}
        if set(config) - allowed:
            raise StorageError("DATABASE_CONFIG_OPTION_UNSUPPORTED")
        if (type(read_only) is not bool or type(connect_timeout) is not int or not 1<=connect_timeout<=10
                or type(statement_ms) is not int or not 50<=statement_ms<=60000
                or type(lock_ms) is not int or not 0<=lock_ms<=10000):
            raise StorageError("DATABASE_SESSION_BUDGET_INVALID")
        import psycopg
        from psycopg.rows import dict_row
        self.instance_id = instance_id
        self.expected_database = expected_database
        self.conn = psycopg.connect(**dict(config, connect_timeout=connect_timeout), autocommit=True,
            row_factory=dict_row, application_name="P24.UserID.storage",
            options=f"-c statement_timeout={statement_ms} -c lock_timeout={lock_ms} -c jit=off"
                    +(" -c default_transaction_read_only=on" if read_only else ""))
        try:
            actual = self.conn.execute("SELECT current_database() AS name").fetchone()["name"]
            if actual != expected_database:
                raise StorageError("ACTUAL_DATABASE_MISMATCH")
            if bootstrap:
                # Serialize the two bootstrap catalog reads with the DDL writer;
                # otherwise a concurrent first migration can appear unrelated.
                with self.conn.transaction():
                    self.conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("userid:migration"),))
                    self.guard(bootstrap=True)
            else:
                self.guard()
        except BaseException:
            self.conn.close()
            raise

    def close(self):
        self.conn.close()

    def guard(self, *, bootstrap=False):
        exists = self.conn.execute("SELECT to_regclass('userid.instance') AS relation").fetchone()["relation"]
        if not exists:
            if not bootstrap:
                raise StorageError("USERID_MIGRATION_REQUIRED")
            objects = self.conn.execute("""SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'
                AND c.relkind IN ('r','p','v','m','f','S') LIMIT 1""").fetchone()
            if objects:
                raise StorageError("BOOTSTRAP_REQUIRES_EMPTY_DATABASE")
            return
        rows = self.conn.execute("SELECT * FROM userid.instance").fetchall()
        expected = (self.instance_id, STORAGE_VERSION, CONTRACT_VERSION, IDENTITY_POLICY_VERSION, FEATURE_VERSION)
        if len(rows) != 1 or tuple(rows[0][k] for k in (
                "instance_id", "storage_version", "contract_version", "identity_policy_version", "feature_version")) != expected:
            raise StorageError("DATABASE_INSTANCE_OR_CONTRACT_MISMATCH")

    def migrate(self, *, fault=None):
        from psycopg.pq import TransactionStatus
        if self.conn.info.transaction_status != TransactionStatus.IDLE:
            raise StorageError("MIGRATION_MUST_OWN_TRANSACTION")
        files = sorted(MIGRATIONS.glob("[0-9][0-9][0-9]_*.sql"))
        expected = {int(p.name[:3]): hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
        with self.conn.transaction():
            self.conn.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("userid:migration"),))
            self.guard(bootstrap=True)
            initialized = self.conn.execute("SELECT to_regclass('userid.schema_migrations') AS relation").fetchone()["relation"]
            applied = {r["version"]: r["sha256"] for r in self.conn.execute(
                "SELECT version,sha256 FROM userid.schema_migrations").fetchall()} if initialized else {}
            if any(expected.get(v) != sha for v, sha in applied.items()):
                raise StorageError("MIGRATION_HISTORY_DRIFT")
            for path in files:
                version = int(path.name[:3])
                if version in applied:
                    continue
                self.conn.execute(path.read_text(encoding="utf-8"), prepare=False)
                if fault:
                    fault("after_schema")
                if version == 1:
                    self.conn.execute("INSERT INTO userid.instance VALUES(true,%s,%s,%s,%s,%s)",
                        (self.instance_id, STORAGE_VERSION, CONTRACT_VERSION, IDENTITY_POLICY_VERSION, FEATURE_VERSION))
                self.conn.execute("INSERT INTO userid.schema_migrations VALUES(%s,%s,%s)",
                                  (version, expected[version], time.time_ns()))
        self.guard()
        return dict(storage_version=STORAGE_VERSION, contract_version=CONTRACT_VERSION, migrations=sorted(expected))


def create_database(maintenance_config, name):
    """Explicit administrative operation. Never called by import or Repository."""
    database_name(name)
    if not isinstance(maintenance_config, dict) or maintenance_config.get("dbname") != "postgres":
        raise StorageError("EXPLICIT_MAINTENANCE_DATABASE_REQUIRED")
    import psycopg
    from psycopg import sql
    with psycopg.connect(**maintenance_config, autocommit=True) as conn:
        if conn.execute("SELECT 1 FROM pg_database WHERE datname=%s", (name,)).fetchone():
            raise StorageError("DATABASE_ALREADY_EXISTS")
        conn.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
