"""Bounded one-window execution. Scheduling and live collection belong to WP05."""
from .policy import Policy,SUMMARY_VERSION
from .engine import evaluate
from dataclasses import replace
import time


def run_one(repository,source_scope,policy=Policy(),*,fault=None):
    from psycopg.errors import LockNotAvailable
    try:
        return _run_one(repository,source_scope,policy,fault=fault)
    except LockNotAvailable:
        # A concurrent publication owns the source lock. The transaction has
        # rolled back; leave the window pending and let the worker wait/retry.
        return dict(status="WAITING_FOR_SOURCE_LOCK")


def _run_one(repository,source_scope,policy,*,fault=None):
    selected=repository.select_work(source_scope,model_version=policy.model_version,summary_version=SUMMARY_VERSION)
    if selected is None:return dict(status="IDLE")
    started=time.perf_counter()
    work=repository.snapshot(source_scope,selected["start_ns"],model_version=policy.model_version,
        summary_version=SUMMARY_VERSION,reference_windows=policy.reference_windows,include_entities=True,analysis_policy=policy)
    snapped=time.perf_counter()
    # Do not ACK a later window against an unfinished predecessor. A missing
    # source window is coverage uncertainty; a dirty available one needs work.
    if any(r["status"] in ("DIRTY","INCOMPATIBLE") for r in work.references):
        return dict(status="REFERENCE_REBUILD_REQUIRED",window_start_ns=work.start_ns)
    result=evaluate(work,policy)
    computed=time.perf_counter()
    actor_stats=dict(work.actor_references.stats) if work.actor_references is not None else {}
    if actor_stats:
        stats=work.read_stats
        work=replace(work,read_stats=(stats[0],stats[1],stats[2]+actor_stats['loaded_rows'],
            actor_stats['peak_retained_bytes'],stats[4]+actor_stats['batches']))
    receipt=repository.commit_analysis(work,result.summary,result.findings,entities=result.entities,fault=fault)
    committed=time.perf_counter()
    return dict(receipt,window_start_ns=work.start_ns,health=result.health,decisions=result.summary["decision_count"],
        actor_references=actor_stats,phase_seconds=dict(snapshot=snapped-started,
            actor_reference_read=actor_stats.get('read_seconds',0.),
            computation=max(0.,computed-snapped-actor_stats.get('read_seconds',0.)),publication=committed-computed))
