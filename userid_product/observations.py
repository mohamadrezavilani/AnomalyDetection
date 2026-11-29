"""Bounded, idempotent trace and reported-provider observations (CR-004).

No provider payload is an identity. Provider labels describe what was reported,
never payment settlement, authenticated-account kind or a verified OTP.
"""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

from compact_behavior import extract as content

CATALOG = Path(__file__).resolve().parents[1]/"compact_product"/"provider_rules.json"
CATALOG_SHA = hashlib.sha256(CATALOG.read_bytes()).hexdigest()
if CATALOG_SHA != "10a0d1d4dc6139be3a2bfc6ca850a03bc66e83eee46a7074e4f41106aa7e1000":
    raise ValueError("REVIEWED_PROVIDER_CATALOG_CHANGED")
BY_CLIENT = {path: rule for rule in json.loads(CATALOG.read_text(encoding="utf-8")) for path in rule.get("clients", ())}
MAX_PATHS = 64
MAX_EVENTS_PER_PATH = 64


def fragment(row, event_time, message):
    path, status = content.field(row, "CallPath")
    limited = status == "conflicting" or isinstance(path, str) and len(path) > 256
    entries = []
    if status == "present" and isinstance(path, str) and 0 < len(path) <= 256:
        # Call paths are structural names, never messages or payloads.
        path = content.LINE.sub("", path)
        if path:
            entries.append(dict(path=path, first_ns=event_time, last_ns=event_time, undated=event_time is None,
                                events=[content.digest([path,event_time,message])],count_limited=False))
    return dict(limited=limited, entries=entries)


def merge(left, right):
    paths = {}
    for entry in left["entries"] + right["entries"]:
        key = entry["path"]
        if key not in paths:
            paths[key] = deepcopy(entry)
        else:
            old = paths[key]
            first = [x for x in (old["first_ns"],entry["first_ns"]) if x is not None]
            last = [x for x in (old["last_ns"],entry["last_ns"]) if x is not None]
            old.update(first_ns=min(first,key=int) if first else None,
                       last_ns=max(last,key=int) if last else None,
                       undated=old["undated"] or entry["undated"])
            events=sorted(set(old["events"])|set(entry["events"]))
            old.update(events=events[:MAX_EVENTS_PER_PATH],
                       count_limited=old["count_limited"] or entry["count_limited"] or len(events)>MAX_EVENTS_PER_PATH)
    return dict(limited=left["limited"] or right["limited"] or len(paths)>MAX_PATHS or any(p["count_limited"] for p in paths.values()),
                entries=[paths[k] for k in sorted(paths)[:MAX_PATHS]])


def trace(state):
    return dict(limited=state["limited"],entries=[dict(path=e["path"],first_ns=e["first_ns"],last_ns=e["last_ns"],
                undated=e["undated"],count=len(e["events"]),count_complete=not e["count_limited"]) for e in state["entries"]])


def timing(facts, body):
    value = body.get("reported_duration") if body else None
    return dict(reported_duration_ms=value if isinstance(value,(int,float)) and not isinstance(value,bool) and value>=0 else None,
                first_evidence_ns=str(facts["first_ns"]) if facts["first_ns"] is not None else None,
                last_evidence_ns=str(facts["last_ns"]) if facts["last_ns"] is not None else None)


def business(facts, body):
    result = dict(status="UNAVAILABLE",provider=None,code=None,reported_class=None,observed_at_ns=None,catalog_sha256=CATALOG_SHA)
    if not body or facts["issues"] or body["features"].get("output_basis") != "reviewed_same_request_provider":
        return result
    candidates = [x for x in facts["outputs"] if x["path"] in BY_CLIENT]
    if len(candidates)!=1:
        return result
    output = candidates[0]
    inputs = [x for x in facts["inputs"] if x["path"]==output["path"]]
    if (len(inputs)!=1 or output.get("observed_at_ns") is None
            or inputs[0].get("observed_at_ns")!=output["observed_at_ns"]
            or any(x["path"]==output["path"] for x in facts["parse_errors"])):
        return result
    value = output.get("value")
    if isinstance(value,list) and len(value)==1:
        value=value[0]
    if not isinstance(value,dict):
        return result
    status = value.get("Status")
    code = status.get("Code") if isinstance(status,dict) else None
    rule = BY_CLIENT[output["path"]]
    if not isinstance(code,str) or code not in rule["outcomes"]:
        return result
    result.update(status="OBSERVED",provider=output["path"],code=code,
                  reported_class=rule["outcomes"][code][0],observed_at_ns=str(output["observed_at_ns"]))
    return result
