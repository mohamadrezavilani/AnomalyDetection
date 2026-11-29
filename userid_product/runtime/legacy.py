"""Reviewable old-writer freeze; no old collector is restarted by rollback."""
import os
from pathlib import Path
import subprocess
import time
import psutil

from . import RuntimeErrorCode
from .config import sha
from .files import read, save
from .tasks import powershell
from .archive import inventory_database
from .version import verify


def processes(cfg):
    legacy = cfg.body["legacy"]
    if legacy is None:
        raise RuntimeErrorCode("LEGACY_CONFIGURATION_REQUIRED")
    result = []
    for p in psutil.process_iter(["pid", "create_time", "cmdline"]):
        matched=False
        try:
            cmd = p.info["cmdline"] or []
            if "-m" not in cmd:
                continue
            args = cmd[cmd.index("-m") + 1:]
            if not args or args[0] != "compact_product" or "--project" not in args:
                continue
            project = args[args.index("--project") + 1]
            if Path(project).resolve() != Path(legacy["project_root"]).resolve():
                continue
            matched=True
            if Path(p.cwd()).resolve()!=Path(legacy["code_root"]).resolve():
                raise RuntimeErrorCode("LEGACY_PROCESS_CODE_OWNER_UNVERIFIED")
            role = {"supervise": "supervisor", "history-worker": "history"}.get(args[1])
            if args[1] == "worker" and len(args) > 2 and args[2] in ("ingest", "analysis", "web"):
                role = args[2]
            if role is None:
                raise RuntimeErrorCode("UNRECOGNIZED_LEGACY_PROCESS")
            result.append(dict(pid=p.pid, created_at=p.info["create_time"], role=role, command_hash=sha(cmd)))
        except psutil.NoSuchProcess:
            continue
        except psutil.AccessDenied:
            if matched:raise RuntimeErrorCode("LEGACY_PROCESS_OWNER_UNREADABLE")
            continue
    return sorted(result, key=lambda x: x["pid"])


def tasks(cfg, *, disable=False, expected=None):
    if os.name != "nt":
        return []
    script = r"""
$ErrorActionPreference='Stop'
$result=@()
foreach($name in @('P24-CompactProduct','P24-CompactHistory')){
  $t=Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if($t){
    $xml=Export-ScheduledTask -TaskName $name
    $a=@($t.Actions)
    if($a.Count -ne 1 -or $a[0].WorkingDirectory -ine $env:P24_OLD_CODE -or
       -not $a[0].Arguments.Contains($env:P24_OLD_PROJECT)){throw 'LEGACY_TASK_OWNER_UNVERIFIED'}
    $result+=@{name=$name;xml=$xml;enabled=[bool]$t.Settings.Enabled;executable=$a[0].Execute;arguments=$a[0].Arguments}
  }
}
@{tasks=$result} | ConvertTo-Json -Compress -Depth 8
"""
    values = dict(P24_OLD_CODE=str(Path(cfg.body["legacy"]["code_root"]).resolve()),
                  P24_OLD_PROJECT=str(Path(cfg.body["legacy"]["project_root"]).resolve()))
    found = powershell(script, values)["tasks"]
    found = sorted(found, key=lambda r: r["name"])
    for item in found:
        validate_task_action(cfg, item)
    normalized = [dict(name=r["name"], sha256=sha(r["xml"]), action_sha256=sha([r["name"],r["executable"],r["arguments"]]), enabled=r["enabled"]) for r in found]
    if disable:
        if normalized != expected:
            raise RuntimeErrorCode("LEGACY_TASKS_CHANGED_REINVENTORY")
        for item in normalized:
            # Recheck exported XML inside the mutation call, not only in the
            # earlier inventory. A different task action must never be disabled.
            script2 = r"""
$ErrorActionPreference='Stop'
$xml=Export-ScheduledTask -TaskName $env:P24_OLD_TASK
if($xml -cne $env:P24_OLD_XML){throw 'LEGACY_TASK_CHANGED'}
Disable-ScheduledTask -TaskName $env:P24_OLD_TASK | Out-Null
@{status='DISABLED'} | ConvertTo-Json -Compress
"""
            original = next(r["xml"] for r in found if r["name"] == item["name"])
            powershell(script2, {**values, "P24_OLD_TASK": item["name"], "P24_OLD_XML": original})
    return normalized


def validate_task_action(cfg, item):
    """Match the old launcher's exact project argument, not a path substring."""
    legacy = cfg.body["legacy"]
    if item["name"] == "P24-CompactProduct":
        expected = subprocess.list2cmdline(["-X", "utf8", "-B", "-m", "compact_product", "supervise",
                                           "--project", str(Path(legacy["project_root"]).resolve())])
        valid = item["arguments"] == expected and Path(item["executable"]).name.lower() in ("python.exe", "pythonw.exe")
    elif item["name"] == "P24-CompactHistory":
        expected = subprocess.list2cmdline(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File",
            str(Path(legacy["code_root"])/"compact_product/History_Compact_Product.ps1"),
            "-Action", "Worker", "-Project", str(Path(legacy["project_root"]).resolve())]) + " -Python "
        python = item["arguments"][len(expected):].strip('"') if item["arguments"].startswith(expected) else ""
        valid = (Path(item["executable"]).name.lower() == "powershell.exe" and
                 Path(python).is_absolute() and Path(python).name.lower() == "python.exe" and '"' not in python)
    else:
        valid = False
    if not valid:
        raise RuntimeErrorCode("LEGACY_TASK_ACTION_OWNER_UNVERIFIED")


def inventory(cfg):
    from compact_product.version import verify as legacy_verify
    result = dict(version="userid-legacy-inventory-1", legacy=cfg.body["legacy"],
                  package=legacy_verify(Path(cfg.body["legacy"]["code_root"])),
                  processes=processes(cfg), tasks=tasks(cfg), database=inventory_database(cfg))
    result["inventory_hash"] = sha(result)
    return result


def acceptance(cfg, path):
    result = read(path)
    required = ("native", "browser", "recovery", "capacity", "legacy_restore")
    if (not isinstance(result, dict) or result.get("package_sha256") != verify(cfg.code)["source_sha256"] or
            any(result.get(k) != "PASS" for k in required)):
        raise RuntimeErrorCode("CUTOVER_ACCEPTANCE_EVIDENCE_REQUIRED")
    return result


def require_frozen(cfg):
    frozen = read(cfg.data / "legacy-frozen.json", {})
    if (frozen.get("instance_id") != cfg.instance or frozen.get("config_hash") != cfg.config_hash or
            frozen.get("final_backup_restore") != "VERIFIED"):
        raise RuntimeErrorCode("LEGACY_FINAL_RESTORE_VERIFICATION_REQUIRED")
    if processes(cfg) or any(t["enabled"] for t in tasks(cfg)):
        raise RuntimeErrorCode("LEGACY_WRITER_OR_AUTOSTART_RETURNED")
    from urllib.request import urlopen
    from .archive import archive_running
    if not archive_running(cfg):
        raise RuntimeErrorCode("LEGACY_ARCHIVE_NOT_RUNNING")
    host = cfg.body["bind_host"]
    host = "127.0.0.1" if host == "0.0.0.0" else "::1" if host == "::" else host
    authority = "[" + host + "]" if ":" in host else host
    try:
        with urlopen("http://" + authority + ":" + str(cfg.body["legacy"]["web_port"]) + "/healthz", timeout=3) as reply:
            if reply.headers.get("X-P24-Archive") != "read-only":
                raise RuntimeErrorCode("LEGACY_ARCHIVE_NOT_CONFIRMED")
    except OSError:
        raise RuntimeErrorCode("LEGACY_ARCHIVE_NOT_CONFIRMED") from None


def ownership(inventory):
    """Live row counts and latest dates are observations, not ownership."""
    return dict(legacy=inventory["legacy"],package=inventory["package"],
        database={k:inventory["database"][k] for k in ("database","connection_read_only","role_select_only")},
        tasks=[dict(name=t["name"],action_sha256=t.get("action_sha256",t["sha256"])) for t in inventory["tasks"]])


def preflight_tokens(cfg,observed,allowed=None):
    project=Path(cfg.body["legacy"]["project_root"])
    result=[]
    for process in observed:
        info=read(project/"compact_runtime"/(process["role"]+".json"),{})
        if info.get("process_pid")!=process["pid"] or not info.get("command_token"):
            raise RuntimeErrorCode("LEGACY_STOP_TOKEN_UNVERIFIED")
        try:
            actual=psutil.Process(process["pid"])
            cmd=actual.cmdline()
            if actual.create_time()!=process["created_at"] or sha(cmd)!=process["command_hash"] or info["command_token"] not in cmd:
                raise RuntimeErrorCode("LEGACY_STOP_TOKEN_UNVERIFIED")
        except psutil.NoSuchProcess:continue
        if allowed is not None and process not in allowed:raise RuntimeErrorCode("LEGACY_NEW_PROCESS_REINVENTORY")
        result.append(dict(process=process,token=info["command_token"]))
    return result


def freeze(cfg, inventory_path, *, apply=False, acceptance_path=None, timeout=180):
    prior=read(inventory_path);current=inventory(cfg)
    if not isinstance(prior,dict) or ownership(prior)!=ownership(current):
        raise RuntimeErrorCode("LEGACY_INVENTORY_CHANGED")
    journal_path=cfg.data/"legacy-freeze-progress.json"
    journal=read(journal_path)
    if journal and (journal.get("config_hash")!=cfg.config_hash or journal.get("ownership")!=ownership(current)):
        raise RuntimeErrorCode("LEGACY_FREEZE_OWNER_CHANGED")
    allowed=journal["processes"] if journal else prior["processes"]
    # Validate every remaining role before disabling even the first Task.
    tokens=preflight_tokens(cfg,current["processes"],allowed)
    if not apply:
        return dict(status="PLAN_ONLY", operation="legacy-freeze", inventory_hash=current["inventory_hash"],
                    disable_tasks=current["tasks"], stop_roles=["supervisor", "history", "ingest", "analysis", "web"],
                    preserve_database=True, archive_port=cfg.body["legacy"]["web_port"], new_port=5022,
                    new_collectors_started=False,resume_phase=journal.get("phase") if journal else None)
    if acceptance_path is None:raise RuntimeErrorCode("CUTOVER_ACCEPTANCE_EVIDENCE_REQUIRED")
    from .processes import require_prepared
    require_prepared(cfg)
    acceptance(cfg, acceptance_path)
    if journal is None:
        journal=dict(config_hash=cfg.config_hash,ownership=ownership(current),processes=current["processes"],phase="PREFLIGHT_COMPLETE")
        save(journal_path,journal)
    tasks(cfg, disable=True, expected=current["tasks"])
    journal["phase"]="TASKS_DISABLED";save(journal_path,journal)
    # Stop supervision first. Tokens come from the pinned old installation's
    # own heartbeat; do not call its startup/status helpers with init side effects.
    project = Path(cfg.body["legacy"]["project_root"])
    for group in (("supervisor",), ("history", "ingest", "analysis", "web")):
        selected = [p for p in processes(cfg) if p["role"] in group]
        for item in tokens:
            if item["process"]["role"] not in group:continue
            save(project/"compact_runtime"/(item["process"]["role"]+".stop"),dict(token=item["token"]))
        journal["phase"]="STOPPING_"+group[0].upper();save(journal_path,journal)
        deadline = time.monotonic() + timeout
        while any(p["role"] in group for p in processes(cfg)) and time.monotonic() < deadline:
            time.sleep(.2)
        if any(p["role"] in group for p in processes(cfg)):
            raise RuntimeErrorCode("LEGACY_STOP_PENDING_NO_BLIND_PID_KILL")
    after = inventory(cfg)
    if after["processes"] or any(t["enabled"] for t in after["tasks"]):
        raise RuntimeErrorCode("LEGACY_WRITERS_NOT_FROZEN")
    receipt = dict(status="LEGACY_FROZEN_DATABASE_PRESERVED", instance_id=cfg.instance,
                   config_hash=cfg.config_hash, inventory=after, new_collectors_started=False,
                   final_backup_restore="PENDING", frozen_at_ns=str(time.time_ns()))
    save(cfg.data / "legacy-frozen.json", receipt)
    journal["phase"]="WRITERS_FROZEN";save(journal_path,journal)
    # Archive is a separate process and remains independent of UserID stop.
    save(cfg.data / "archive-desired.json", dict(enabled=True))
    from .archive import archive_running
    if not archive_running(cfg):
        with (cfg.data / "logs" / "archive.log").open("ab") as log:
            child = subprocess.Popen([cfg.body["python_executable"], "-X", "utf8", "-B", "-m",
                "userid_product.runtime", "archive-web", "--config", str(cfg.path)],
                cwd=cfg.code, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0), start_new_session=os.name != "nt")
            from .processes import _children
            _children.append(child)
    deadline = time.monotonic() + 30
    from .archive import archive_running
    while time.monotonic() < deadline:
        if archive_running(cfg) and read(cfg.data / "archive.json", {}).get("status") == "ARCHIVE_LISTENING":
            journal["phase"]="ARCHIVE_LISTENING";save(journal_path,journal)
            return receipt
        time.sleep(.2)
    raise RuntimeErrorCode("LEGACY_STOPPED_ARCHIVE_START_NOT_CONFIRMED")
