"""Explicit, bounded rebuilding of WP04's disposable read projection.

This command neither migrates a database nor evaluates a detector. It never
discovers production settings. Each invocation processes at most one batch.
"""
import argparse
import json
from pathlib import Path
from compact_behavior.json_value import unique_object
from .identity import scope,nanoseconds
from .storage import Database,Repository,StorageError
from . import read_model


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connection-json",type=Path,required=True)
    parser.add_argument("--database",required=True)
    parser.add_argument("--instance-id",required=True)
    parser.add_argument("--source-scope",required=True)
    parser.add_argument("--after-ns")
    parser.add_argument("--limit",type=int,default=20)
    parser.add_argument("--apply",action="store_true",help="Write the bounded projection batch; otherwise only report a plan")
    args=parser.parse_args(argv);db=None
    try:
        scope(args.source_scope)
        if args.after_ns is not None:nanoseconds(args.after_ns)
        if not 1<=args.limit<=200:raise StorageError("READ_MODEL_BATCH_BUDGET")
        config=json.loads(args.connection_json.read_text(encoding="utf-8-sig"),object_pairs_hook=unique_object)
        if not isinstance(config,dict):raise StorageError("CONNECTION_OBJECT_REQUIRED")
        db=Database(config,expected_database=args.database,instance_id=args.instance_id,read_only=not args.apply)
        repo=Repository(db);repo.source_status(args.source_scope)
        if not read_model.installed(db.conn):raise StorageError("READ_MODEL_MIGRATION_REQUIRED")
        if args.apply:
            result=dict(status="CASE_PROJECTION_REBUILT",**read_model.rebuild(repo,args.source_scope,after_ns=args.after_ns,limit=args.limit))
        else:
            rows=db.conn.execute("SELECT start_ns FROM userid.analysis_windows WHERE source_scope=%s AND start_ns>%s ORDER BY start_ns LIMIT %s",
                (args.source_scope,-1 if args.after_ns is None else int(args.after_ns),args.limit)).fetchall()
            result=dict(status="PLAN_ONLY",windows=len(rows),after_ns=str(rows[-1]["start_ns"]) if rows else args.after_ns)
        print(json.dumps(result));return 0
    except (ValueError,OSError) as exc:
        print(json.dumps(dict(status="ERROR",code=str(exc) if isinstance(exc,StorageError) else "REBUILD_CONFIG_INVALID")));return 2
    except Exception:
        print(json.dumps(dict(status="ERROR",code="POSTGRESQL_OPERATION_FAILED")));return 2
    finally:
        if db is not None:db.close()


if __name__=="__main__":raise SystemExit(main())
