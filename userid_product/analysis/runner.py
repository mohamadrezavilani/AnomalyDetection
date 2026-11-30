"""Bounded one-window execution. Scheduling and live collection belong to WP05."""
from .policy import Policy,SUMMARY_VERSION
from .engine import evaluate


def run_one(repository,source_scope,policy=Policy(),*,fault=None):
    selected=repository.select_work(source_scope,model_version=policy.model_version,summary_version=SUMMARY_VERSION)
    if selected is None:return dict(status="IDLE")
    work=repository.snapshot(source_scope,selected["start_ns"],model_version=policy.model_version,
        summary_version=SUMMARY_VERSION,reference_windows=policy.reference_windows,include_entities=True,analysis_policy=policy)
    # Do not ACK a later window against an unfinished predecessor. A missing
    # source window is coverage uncertainty; a dirty available one needs work.
    if any(r["status"] in ("DIRTY","INCOMPATIBLE") for r in work.references):
        return dict(status="REFERENCE_REBUILD_REQUIRED",window_start_ns=work.start_ns)
    result=evaluate(work,policy)
    receipt=repository.commit_analysis(work,result.summary,result.findings,entities=result.entities,fault=fault)
    return dict(receipt,window_start_ns=work.start_ns,health=result.health,decisions=result.summary["decision_count"])
