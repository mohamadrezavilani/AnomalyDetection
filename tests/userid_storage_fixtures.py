"""Synthetic complete source windows and storage-only result fixtures."""
from copy import deepcopy
import json
import time

from compact_behavior.extract import instant, iso
from contracts.userid.validate import ROOT, finding_key
from userid_product.extraction import extract_window
from userid_product.storage.protocol import FIVE
from userid_product.storage.analysis import reference_fingerprint

T = instant("2026-11-28T09:50:00Z")
SEEN = str(T+12*FIVE)


def hit(uid="12", *, rid=1, doc="root", start=T, path="Services.v1/WaterBills", message=None):
    return dict(_index="synthetic-storage",_id=doc,_source=dict(RequestID=f"{rid:032x}",UserID=uid,
        CallPath=path,ExecutionTime="12.5",**{"@timestamp":iso(start+1_000_000_001)},
        message=message if message is not None else "POST https://example.test/api HTTP/1.1 (G00000 | Successful)"))


def batch(source_scope, rows, *, start=T, seen=SEEN):
    class Reader:
        count = 0
        metadata = dict(window_start=iso(start),window_end=iso(start+FIVE),complete=True,count=len(rows),method="export")
        def records(self):
            for row in rows:
                self.count += 1
                yield deepcopy(row)
    return extract_window(Reader(),source_scope,seen)


def finding(work, *, status="INSUFFICIENT_DATA", observed=1):
    r = deepcopy(json.loads((ROOT/"examples.json").read_text(encoding="utf-8"))["AnalysisResult"])
    body = work.behaviors[0] if work.behaviors else None
    actor = body["identity"]["actor_key"] if body else None
    r.update(source_scope=work.source_scope,status=status,observed=observed,model_version=work.model_version,
        actor_key=actor,entity_key=actor,window_start_ns=work.start_ns,window_end_ns=work.end_ns,
        source_epoch=work.source_epoch,reference_epoch=work.reference_epoch,source_window_revision=work.source_window_revision,
        analyzed_at_ns=str(time.time_ns()))
    r["witnesses"] = [dict(behavior_key=body["behavior_key"],behavior_revision=body["revision"])] if body else []
    r["reference"].update(cutoff_ns=work.start_ns,model_version=work.model_version)
    if status in ("ANOMALY","NORMAL"):
        r.update(threshold=10,reason_code="SYNTHETIC_STORAGE_TEST")
        r["reference"].update(basis="PAST_DATA",windows=1,samples=1,fingerprint=reference_fingerprint(work))
    r["finding_key"] = finding_key(r)
    return r
