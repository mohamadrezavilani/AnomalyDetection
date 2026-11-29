"""Frozen Compact presentation, without importing its lifecycle or DDL startup."""
from datetime import datetime
import json
import os
from pathlib import Path
import threading
import time
from zoneinfo import ZoneInfo

from . import RuntimeErrorCode
from .files import read, save, lock
from .config import sha
from .version import verify


def archive_running(cfg):
    import psutil
    info = read(cfg.data / "archive.json", {})
    try:
        p = psutil.Process(info["pid"])
        expected = ["-X", "utf8", "-B", "-m", "userid_product.runtime", "archive-web", "--config", str(cfg.path)]
        return (info.get("instance_id") == cfg.instance and abs(p.create_time()-info["created_at"]) < .01
                and p.cmdline()[1:] == expected and p.status() != psutil.STATUS_ZOMBIE)
    except (KeyError, psutil.Error):
        return False


def connect(cfg):
    import psycopg
    from psycopg.rows import dict_row
    legacy = cfg.body["legacy"]
    if legacy is None:
        raise RuntimeErrorCode("LEGACY_CONFIGURATION_REQUIRED")
    config = cfg.secrets().get("legacy_database")
    if not isinstance(config, dict) or config.get("dbname") != legacy["database_name"]:
        raise RuntimeErrorCode("LEGACY_DATABASE_NAME_MISMATCH")
    allowed = {"dbname", "host", "port", "user", "password", "sslmode", "sslrootcert"}
    if set(config) - allowed:
        raise RuntimeErrorCode("LEGACY_CONNECTION_INVALID")
    conn = psycopg.connect(**config, autocommit=True, row_factory=dict_row, connect_timeout=3,
        options="-c default_transaction_read_only=on -c statement_timeout=3000 -c lock_timeout=150")
    try:
        if conn.execute("SELECT current_database() AS name").fetchone()["name"] != legacy["database_name"]:
            raise RuntimeErrorCode("LEGACY_ACTUAL_DATABASE_MISMATCH")
        role = conn.execute("SELECT rolsuper,rolcreaterole,rolcreatedb FROM pg_roles WHERE rolname=current_user").fetchone()
        if any(role.values()):
            raise RuntimeErrorCode("ARCHIVE_REQUIRES_SELECT_ONLY_ROLE")
        if conn.execute("SELECT has_database_privilege(current_user,current_database(),'CREATE') AS allowed").fetchone()["allowed"]:
            raise RuntimeErrorCode("ARCHIVE_ROLE_CAN_CREATE")
        # Check effective privileges, including inherited roles. Do not rely on a
        # session setting alone: Store's historical constructor supplies options.
        if conn.execute("""SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname NOT IN('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'
            AND c.relkind IN('r','p','v','m','f') AND
            has_table_privilege(current_user,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER') LIMIT 1""").fetchone():
            raise RuntimeErrorCode("ARCHIVE_ROLE_CAN_WRITE")
        if conn.execute("""SELECT 1 FROM pg_namespace WHERE
            nspname NOT IN('pg_catalog','information_schema') AND nspname NOT LIKE 'pg_toast%'
            AND has_schema_privilege(current_user,oid,'CREATE') LIMIT 1""").fetchone():
            raise RuntimeErrorCode("ARCHIVE_ROLE_CAN_CREATE")
        if conn.execute("""SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE c.relkind='S' AND n.nspname NOT IN('pg_catalog','information_schema')
            AND has_sequence_privilege(current_user,c.oid,'USAGE,UPDATE') LIMIT 1""").fetchone():
            raise RuntimeErrorCode("ARCHIVE_ROLE_CAN_ADVANCE_SEQUENCES")
        for schema in (legacy["source_schema"], legacy["ad_schema"]):
            if not conn.execute("SELECT has_schema_privilege(current_user,%s,'USAGE') AS ok", (schema,)).fetchone()["ok"]:
                raise RuntimeErrorCode("ARCHIVE_SCHEMA_NOT_READABLE")
        return conn
    except BaseException:
        conn.close()
        raise


def inventory_database(cfg):
    from psycopg import sql
    legacy = cfg.body["legacy"]
    conn = connect(cfg)
    try:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            if not conn.execute(sql.SQL("SELECT 1 FROM {}.streams WHERE stream_id=%s").format(
                    sql.Identifier(legacy["source_schema"])), (legacy["stream_id"],)).fetchone():
                raise RuntimeErrorCode("LEGACY_STREAM_NOT_FOUND")
            last = conn.execute(sql.SQL("SELECT max(start_ns) AS last FROM {}.windows WHERE stream_id=%s").format(
                sql.Identifier(legacy["source_schema"])), (legacy["stream_id"],)).fetchone()["last"]
            counts = {}
            for schema, tables in ((legacy["source_schema"], ("behaviors", "windows")),
                                   (legacy["ad_schema"], ("findings", "finding_history", "feedback"))):
                for table in tables:
                    counts[schema + "." + table] = conn.execute(sql.SQL(
                        "SELECT count(*) AS n FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))).fetchone()["n"]
        return dict(database=legacy["database_name"], latest_window_ns=str(last) if last is not None else None,
                    rows=counts, default_date=datetime.fromtimestamp(last / 1e9, ZoneInfo("Asia/Tehran")).date().isoformat()
                    if last is not None else None, connection_read_only=True, role_select_only=True)
    finally:
        conn.close()


def create_app(cfg):
    from flask import request, redirect, url_for
    from compact_product.config import Config
    from compact_product.web import create_app as legacy_app
    from compact_product.version import verify as verify_legacy
    legacy = cfg.body["legacy"]
    if verify_legacy(Path(legacy["code_root"])) != verify(cfg.code)["legacy"]:
        raise RuntimeErrorCode("LEGACY_PINNED_PACKAGE_MISMATCH")
    observed = inventory_database(cfg)
    config = Config(source_schema=legacy["source_schema"], ad_schema=legacy["ad_schema"],
                    web_ports=(legacy["web_port"],)).validate()
    app = legacy_app(config, cfg.secrets()["legacy_database"], legacy["stream_id"],
                     secret=cfg.secrets()["web_secret"])
    from .workers import access_control
    access_control(app, cfg)
    @app.before_request
    def archive_only():
        if request.method not in ("GET", "HEAD", "OPTIONS"):
            return "نمایش آرشیوی فقط خواندنی است.", 405
        if request.path == "/incidents" and not request.args.get("date") and observed["default_date"]:
            return redirect(url_for("incidents", **{**request.args.to_dict(), "date": observed["default_date"]}))
    @app.after_request
    def label(response):
        response.headers["X-P24-Archive"] = "read-only"
        response.headers["Cache-Control"] = "no-store"
        if response.mimetype == "text/html" and not response.direct_passthrough:
            text = response.get_data(as_text=True)
            banner = '<aside dir="rtl" style="padding:8px;background:#fff4dc">نمایش آرشیوی؛ دریافت و تحلیل متوقف است. تاریخ پیش‌فرض از آخرین دادهٔ ذخیره‌شده است.</aside>'
            # Preserve the original layout, templates, selectors and witnesses.
            import re
            text = re.sub(r"(<body\b[^>]*>)", lambda m: m.group(1) + banner, text, count=1)
            response.set_data(text)
        return response
    return app, observed


def serve(cfg):
    """Separate archive lifecycle: stopping the new installation does not stop it."""
    from .workers import serve_app
    from .processes import require_prepared
    import psutil
    require_prepared(cfg)
    frozen = read(cfg.data / "legacy-frozen.json", {})
    if frozen.get("instance_id") != cfg.instance or frozen.get("config_hash") != cfg.config_hash:
        raise RuntimeErrorCode("LEGACY_FREEZE_REQUIRED")
    stop = threading.Event()
    with lock(cfg.data / "archive.lock"):
        app, observed = create_app(cfg)
        identity = dict(pid=os.getpid(), created_at=psutil.Process().create_time(), instance_id=cfg.instance)
        save(cfg.data / "archive.json", dict(status="STARTING", **identity))
        def monitor():
            while not stop.wait(1):
                if read(cfg.data / "archive-desired.json", {}).get("enabled") is not True:
                    stop.set()
        thread = threading.Thread(target=monitor, daemon=True)
        thread.start()
        try:
            serve_app(app, cfg.body["bind_host"], cfg.body["legacy"]["web_port"], stop,
                      ready=lambda: save(cfg.data / "archive.json", dict(status="ARCHIVE_LISTENING",
                          **identity, observed=observed)))
        finally:
            stop.set()
            thread.join(3)
            save(cfg.data / "archive.json", dict(status="ARCHIVE_STOPPED", instance_id=cfg.instance))
