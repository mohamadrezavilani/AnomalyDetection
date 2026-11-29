"""Windows Task Scheduler adapter with exact action ownership and no passwords."""
import json
import os
import subprocess
from . import RuntimeErrorCode
from .processes import command


def name(cfg, role="supervisor"):
    return "P24-UserID-" + cfg.instance + "-" + role


def specification(cfg, role="supervisor"):
    if role not in ("supervisor", "archive"):
        raise RuntimeErrorCode("TASK_ROLE_INVALID")
    if role == "supervisor" and "supervisor" not in cfg.runtime["enabled_roles"]:
        raise RuntimeErrorCode("SUPERVISOR_ROLE_REQUIRED_FOR_AUTOSTART")
    if role == "archive" and cfg.body["legacy"] is None:
        raise RuntimeErrorCode("LEGACY_CONFIGURATION_REQUIRED")
    # A scheduled supervisor receives its own token when it starts; --scheduled
    # is only an entry point and cannot bypass installation/DB ownership.
    return dict(name=name(cfg, role), executable=cfg.body["python_executable"],
                arguments=subprocess.list2cmdline(["-X", "utf8", "-B", "-m", "userid_product.runtime",
                    "scheduled" if role == "supervisor" else "archive-web", "--config", str(cfg.path)]), cwd=str(cfg.code))


def powershell(script, values):
    if os.name != "nt":
        raise RuntimeErrorCode("WINDOWS_TASK_OPERATION_REQUIRED")
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
                            env={**os.environ, **values}, capture_output=True, text=True, timeout=45)
    if result.returncode:
        raise RuntimeErrorCode("WINDOWS_TASK_OPERATION_FAILED")
    try:
        return json.loads(result.stdout.lstrip("\ufeff"))
    except ValueError:
        raise RuntimeErrorCode("WINDOWS_TASK_RESULT_INVALID") from None


def manage(cfg, operation, *, apply=False, role="supervisor"):
    spec = specification(cfg, role)
    if operation not in ("install", "disable", "inspect"):
        raise RuntimeErrorCode("TASK_OPERATION_INVALID")
    if not apply and operation != "inspect":
        return dict(status="PLAN_ONLY", operation="task-" + operation, specification=spec)
    script = r"""
$ErrorActionPreference='Stop'
$task=Get-ScheduledTask -TaskName $env:P24_UID_NAME -ErrorAction SilentlyContinue
if($task){
  $a=@($task.Actions)
  if($a.Count -ne 1 -or $a[0].Execute -cne $env:P24_UID_EXE -or
     $a[0].Arguments -cne $env:P24_UID_ARGS -or $a[0].WorkingDirectory -cne $env:P24_UID_CWD){
    throw 'TASK_ACTION_OWNER_MISMATCH'
  }
}
"""
    if operation == "install":
        script += r"""
$action=New-ScheduledTaskAction -Execute $env:P24_UID_EXE -Argument $env:P24_UID_ARGS -WorkingDirectory $env:P24_UID_CWD
$trigger=New-ScheduledTaskTrigger -AtStartup
$principal=New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest
$settings=New-ScheduledTaskSettingsSet -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) -StartWhenAvailable -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $env:P24_UID_NAME -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
@{status='TASK_INSTALLED_NOT_STARTED';name=$env:P24_UID_NAME} | ConvertTo-Json -Compress
"""
    elif operation == "disable":
        script += r"""
if($task){Disable-ScheduledTask -TaskName $env:P24_UID_NAME | Out-Null}
@{status='TASK_DISABLED';name=$env:P24_UID_NAME} | ConvertTo-Json -Compress
"""
    else:
        script += r"""
@{status='TASK_INSPECTED';name=$env:P24_UID_NAME;exists=[bool]$task;state=if($task){[string]$task.State}else{$null}} | ConvertTo-Json -Compress
"""
    return powershell(script, dict(P24_UID_NAME=spec["name"], P24_UID_EXE=spec["executable"],
                                   P24_UID_ARGS=spec["arguments"], P24_UID_CWD=spec["cwd"]))
