"""Read-only WP05 Windows inventory. No DB connection, imports or task changes.

Run this single stdlib-only file using the existing server Python. The output
contains hashes and deployment facts, never complete process command lines.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess


def package(root):
    result = {}
    for relative in ("compact_product/MANIFEST.json", "compact_behavior/MANIFEST.json"):
        path = root / relative
        if not path.is_file():
            return dict(status="MANIFEST_NOT_FOUND", code_root=str(root))
        value = json.loads(path.read_text(encoding="utf-8-sig"))
        prefix = "compact_behavior/" if relative.startswith("compact_behavior/") else ""
        for name, expected in value["files_sha256"].items():
            p = (root / (prefix+name)).resolve()
            if not p.is_relative_to(root):
                raise ValueError("MANIFEST_PATH_INVALID")
            result[prefix+name] = dict(expected=expected,
                actual=hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None)
    return dict(status="PINNED" if all(r["actual"]==r["expected"] for r in result.values()) else "DRIFT",
                code_root=str(root), checked_files=len(result),
                manifest_sha256=hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest())


def inspect(project):
    project = Path(project).resolve()
    if not project.is_dir():
        raise ValueError("EXISTING_PROJECT_REQUIRED")
    candidates = [package(root) for root in (project, project/"AnomalyDetection")
                  if (root/"compact_product/MANIFEST.json").is_file()]
    result = dict(status="READ_ONLY_HOST_INVENTORY", project_root=str(project), packages=candidates,
                  database_contacted=False, tasks_changed=False, workers_changed=False)
    if os.name != "nt":
        result.update(host_platform="NON_WINDOWS", windows_inventory="NOT_RUN")
        return result
    script = r"""
$ErrorActionPreference='Stop'
$processes=@()
Get-CimInstance Win32_Process | Where-Object {$_.CommandLine -and $_.CommandLine.Contains('compact_product') -and $_.CommandLine.Contains($env:P24_UID_INSPECT_PROJECT)} | ForEach-Object {
  $bytes=[System.Text.Encoding]::UTF8.GetBytes($_.CommandLine)
  $hash=([System.BitConverter]::ToString([System.Security.Cryptography.SHA256]::Create().ComputeHash($bytes))).Replace('-','').ToLowerInvariant()
  $processes+=@{pid=$_.ProcessId;parent_pid=$_.ParentProcessId;created=[string]$_.CreationDate;command_sha256=$hash}
}
$tasks=@()
Get-ScheduledTask | Where-Object {$_.TaskName -like 'P24-*'} | ForEach-Object {
  $xml=Export-ScheduledTask -TaskName $_.TaskName -TaskPath $_.TaskPath
  $bytes=[System.Text.Encoding]::UTF8.GetBytes($xml)
  $hash=([System.BitConverter]::ToString([System.Security.Cryptography.SHA256]::Create().ComputeHash($bytes))).Replace('-','').ToLowerInvariant()
  $tasks+=@{name=$_.TaskName;path=$_.TaskPath;state=[string]$_.State;enabled=[bool]$_.Settings.Enabled;definition_sha256=$hash;actions=@($_.Actions | ForEach-Object {@{executable=$_.Execute;working_directory=$_.WorkingDirectory}})}
}
$ports=@(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue | Where-Object {$_.LocalPort -in @(5021,5022)} | ForEach-Object {@{address=$_.LocalAddress;port=$_.LocalPort;pid=$_.OwningProcess}})
@{processes=$processes;tasks=$tasks;ports=$ports} | ConvertTo-Json -Compress -Depth 8
"""
    observed = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
        env={**os.environ, "P24_UID_INSPECT_PROJECT": str(project)}, capture_output=True, text=True, timeout=45)
    if observed.returncode:
        raise ValueError("WINDOWS_READ_ONLY_INVENTORY_FAILED")
    result.update(json.loads(observed.stdout.lstrip("\ufeff")))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        result = inspect(args.project)
        args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(dict(status=result["status"], output=str(args.output), database_contacted=False,
                              tasks_changed=False, workers_changed=False)))
        return 0
    except Exception:
        print(json.dumps(dict(status="HOST_INVENTORY_FAILED", database_contacted=False,
                              tasks_changed=False, workers_changed=False)))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
