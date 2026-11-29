"""Explicit UserID lifecycle. Mutations default to PLAN_ONLY without --apply."""
import argparse
import json
import signal
import sys
import uuid

from . import RuntimeErrorCode
from .config import Settings
from .files import read, save
from .processes import Lease, ROLES, require_prepared, start, stop, supervise
from .workers import work, web, error_code
from .operations import prepare, probe, retry_source
from .version import verify


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "status", "version", "start", "stop", "rollback",
        "run", "scheduled", "task-install", "task-disable", "task-inspect", "backup", "restore",
        "legacy-inventory", "legacy-freeze", "legacy-backup", "legacy-restore", "archive-web", "archive-stop", "retry-source"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--create-database", action="store_true")
    parser.add_argument("--role", choices=ROLES + ("archive",), default="supervisor")
    parser.add_argument("--token")
    parser.add_argument("--pg-bin")
    parser.add_argument("--receipt")
    parser.add_argument("--target")
    parser.add_argument("--acceptance")
    args = parser.parse_args(argv)
    lease = None
    state = "STOPPED"
    try:
        cfg = Settings.load(args.config)
        op = args.operation
        if op == "prepare":
            result = prepare(cfg, apply=args.apply, create=args.create_database)
        elif op == "version":
            result = verify(cfg.code)
        elif op == "status":
            result = probe(cfg)
        elif op == "retry-source":
            result = retry_source(cfg, apply=args.apply)
        elif op in ("start", "stop", "rollback"):
            if not args.apply:
                result = dict(status="PLAN_ONLY", operation=op, instance_id=cfg.instance,
                              roles=cfg.runtime["enabled_roles"], port=5022, legacy_writers_restarted=False)
            elif op == "start":
                result = start(cfg)
            else:
                if op == "rollback" and sys.platform == "win32":
                    from .tasks import manage
                    manage(cfg, "disable", apply=True)
                result = stop(cfg)
                result["legacy_writers_restarted"] = False
        elif op in ("run", "scheduled"):
            role = "supervisor" if op == "scheduled" else args.role
            if op == "scheduled" and role not in read(cfg.data / "desired.json", {}).get("roles", []):
                result = dict(status="AUTOSTART_DISABLED_BY_DESIRED_STATE")
            else:
                lease = Lease(cfg, role, args.token or uuid.uuid4().hex)
                for sig in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(sig, lambda *_: lease.stop.set())
                if role == "supervisor":
                    supervise(lease)
                elif role == "web":
                    web(lease)
                else:
                    state = work(lease)
                result = dict(status=state)
        elif op.startswith("task-"):
            from .tasks import manage
            result = manage(cfg, op[5:], apply=args.apply, role=args.role)
        elif op in ("backup", "restore", "legacy-backup", "legacy-restore"):
            from . import backup
            if not args.pg_bin or op.endswith("restore") and (not args.receipt or not args.target):
                raise RuntimeErrorCode("BACKUP_RESTORE_ARGUMENTS_REQUIRED")
            function = getattr(backup, op.replace("-", "_"))
            result = function(cfg, args.receipt, args.target, args.pg_bin, apply=args.apply) if op.endswith("restore") else function(cfg, args.pg_bin, apply=args.apply)
        elif op == "legacy-inventory":
            from .legacy import inventory
            result = inventory(cfg)
            if args.receipt:
                save(args.receipt, result)
        elif op == "legacy-freeze":
            from .legacy import freeze
            if not args.receipt:
                raise RuntimeErrorCode("LEGACY_INVENTORY_RECEIPT_REQUIRED")
            result = freeze(cfg, args.receipt, apply=args.apply, acceptance_path=args.acceptance)
        elif op == "archive-web":
            from .archive import serve
            serve(cfg)
            result = dict(status="ARCHIVE_STOPPED")
        elif op == "archive-stop":
            result = dict(status="PLAN_ONLY", operation=op)
            if args.apply:
                require_prepared(cfg)
                save(cfg.data / "archive-desired.json", dict(enabled=False))
                result = dict(status="ARCHIVE_STOP_REQUESTED")
        # Process tokens and command lines are internal control records.
        if "roles" in result and isinstance(result["roles"], dict):
            result["roles"] = {k: {n: v for n, v in item.items() if n != "token"} for k, item in result["roles"].items()}
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 0
    except Exception as exc:
        code = error_code(exc)
        if lease is not None:
            state = "BLOCKED"
            lease.info["failure"] = code
        print(json.dumps(dict(status="ERROR", code=code)), flush=True)
        return 2
    finally:
        if lease is not None:
            lease.close(state=state)


if __name__ == "__main__":
    raise SystemExit(main())
