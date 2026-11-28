"""Explicit database preparation for a future independent installation.

No production config discovery, collector startup or legacy migration. Creation
requires a separate maintenance connection; migration requires the target DB.
"""
import argparse
import json
from pathlib import Path

from compact_behavior.json_value import unique_object
from .storage import Database,StorageError
from .storage.database import create_database,database_name


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation",choices=("create","migrate","status"))
    parser.add_argument("--connection-json",type=Path,required=True)
    parser.add_argument("--database",required=True)
    parser.add_argument("--instance-id",required=True)
    args = parser.parse_args(argv)
    db = None
    try:
        database_name(args.database)
        config = json.loads(args.connection_json.read_text(encoding="utf-8-sig"),object_pairs_hook=unique_object)
        if not isinstance(config,dict):
            raise StorageError("CONNECTION_OBJECT_REQUIRED")
        if args.operation=="create":
            create_database(config,args.database)
            result = dict(status="DATABASE_CREATED",database_name=args.database)
        else:
            db = Database(config,expected_database=args.database,instance_id=args.instance_id,bootstrap=args.operation=="migrate")
            if args.operation=="migrate":
                result = dict(status="MIGRATED",**db.migrate())
            else:
                result = dict(status="READY",instance_id=args.instance_id,database_name=args.database,
                    sources=db.conn.execute("SELECT count(*) AS n FROM userid.sources").fetchone()["n"])
        print(json.dumps(result))
        return 0
    except (ValueError,OSError) as exc:
        code = str(exc) if isinstance(exc,StorageError) else "CONNECTION_FILE_INVALID"
        print(json.dumps(dict(status="ERROR",code=code)))
        return 2
    except Exception:
        # Database exceptions can contain DSNs or private row values.
        print(json.dumps(dict(status="ERROR",code="POSTGRESQL_OPERATION_FAILED")))
        return 2
    finally:
        if db is not None:
            db.close()


if __name__=="__main__":
    raise SystemExit(main())
