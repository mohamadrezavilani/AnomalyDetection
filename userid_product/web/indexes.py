"""Explicit optional IP search index; never DDL in a web request or migration.

Plan by default. --apply builds concurrently on the independently guarded UserID
database. Ingest and analysis need not stop. A name collision is never replaced.
"""
import argparse
import json

from userid_product.storage import Database
from .explorer import IP_EXPRESSION, ip_index_ready


def prepare(connection, *, expected_database, instance_id, apply=False):
    db=Database(connection,expected_database=expected_database,instance_id=instance_id,
                read_only=not apply,statement_ms=60000,lock_ms=1000)
    class Catalog:
        def one(self,sql,args=()): return db.conn.execute(sql,args).fetchone()
    try:
        if ip_index_ready(Catalog()): return dict(status="IP_INDEX_READY",database_mutated=False)
        exists=db.conn.execute("SELECT to_regclass('userid.userid_web_ip_values') AS name").fetchone()["name"]
        if exists: raise ValueError("IP_INDEX_INVALID_OR_NAME_COLLISION_REVIEW_REQUIRED")
        if not apply: return dict(status="IP_INDEX_PLANNED",database_mutated=False,concurrently=True)
        # A long concurrent build has an explicit 30 minute cap and a short DDL
        # lock cap. It does not hold a transaction spanning application reads.
        db.conn.execute("SET statement_timeout='30min'")
        db.conn.execute("CREATE INDEX CONCURRENTLY userid_web_ip_values ON userid.behaviors USING gin (("+IP_EXPRESSION+") jsonb_path_ops)")
        if not ip_index_ready(Catalog()): raise ValueError("IP_INDEX_NOT_READY")
        return dict(status="IP_INDEX_READY",database_mutated=True,concurrently=True)
    finally: db.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",required=True)
    parser.add_argument("--apply",action="store_true")
    args=parser.parse_args()
    try:
        from userid_product.runtime.config import Settings
        cfg=Settings.load(args.config)
        result=prepare(cfg.secrets()["database"],expected_database=cfg.runtime["database_name"],
                       instance_id=cfg.instance,apply=args.apply)
    except Exception as exc:
        # Never echo configuration, SQL, connection strings or exception text.
        result=dict(status="IP_INDEX_PREPARATION_FAILED",error_type=type(exc).__name__)
    print(json.dumps(result))
    return 1 if result["status"]=="IP_INDEX_PREPARATION_FAILED" else 0


if __name__=="__main__": raise SystemExit(main())
