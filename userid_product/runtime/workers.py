"""Bounded complete-window collection, finite rechecks and WP03 execution."""
import re
import threading
import time
from psycopg.errors import LockNotAvailable

from compact_behavior.source import retryable_source_failure
from userid_product.source import ElasticWindow, FIVE
from userid_product.extraction import extract_window
from userid_product.analysis.runner import run_one
from userid_product.storage import Database, Repository, StorageError, StaleFence
from userid_product.web import create_app
from userid_product.web.config import WebConfig
from . import RuntimeErrorCode
from .files import read, save


def database(cfg, *, readonly=False):
    return Database(cfg.secrets()["database"], expected_database=cfg.runtime["database_name"],
                    instance_id=cfg.instance, read_only=readonly)


def available_end(cfg, now_ns=None):
    now_ns = time.time_ns() if now_ns is None else now_ns
    return ((now_ns - cfg.runtime["source_lag_seconds"] * 1_000_000_000) // FIVE) * FIVE


def capture(cfg, repository, start, *, history=False, reader_factory=ElasticWindow, stopped=lambda: False):
    before = repository.source_status(cfg.scope)
    reader = reader_factory(cfg.secrets()["elasticsearch"], start, start + FIVE,
                            page_size=cfg.body["source_page_size"], budget=cfg.body["source_budget_seconds"])
    certificate, batch = extract_window(reader, cfg.scope, str(time.time_ns()))
    if stopped():
        raise RuntimeErrorCode("CAPTURE_STOPPED_BEFORE_PUBLICATION")
    try:
        return repository.publish(certificate, batch, expected_publication_epoch=before["publication_epoch"],
                                  history=history)
    except LockNotAvailable:
        # Publication rolled back after a successful source read. This is not
        # an Elasticsearch failure, nor a committed window or local ACK.
        return dict(status="WAITING_FOR_SOURCE_LOCK",window_start_ns=str(start))
    except StaleFence as exc:
        if str(exc) != "PUBLICATION_FENCE_CHANGED":
            raise
        # Another publisher committed while this source read was in flight.
        # The rejected transaction rolled back; retry with a fresh fence.
        return dict(status="WAITING_FOR_PUBLICATION_FENCE",window_start_ns=str(start))


def ingest_step(cfg, repository, *, reader_factory=ElasticWindow, stopped=lambda: False, now_ns=None):
    path = cfg.data / "ingest.json"
    state = read(path, dict(jobs=[]))
    before = repository.source_status(cfg.scope)
    frontier = int(before["next_ns"])
    if not state["jobs"]:
        if frontier + FIVE > available_end(cfg, now_ns):
            return dict(status="IDLE", next_ns=str(frontier))
        starts = [frontier] + list(range(max(int(before["start_ns"]),
                     frontier - cfg.runtime["overlap_windows"] * FIVE), frontier, FIVE))
        state["jobs"] = [dict(start_ns=str(at), attempts=0, fresh=at == frontier) for at in starts]
        save(path, state)
    job = state["jobs"][0]
    at = int(job["start_ns"])
    if job["fresh"] and at < frontier:
        state["jobs"].pop(0)
        save(path, state)
        return dict(status="RECOVERED_COMMITTED_WINDOW", start_ns=str(at))
    if job["attempts"] >= 3:
        raise RuntimeErrorCode("SOURCE_WINDOW_ATTEMPTS_EXHAUSTED")
    job["attempts"] += 1
    save(path, state)  # A crash counts as an attempt, not a free infinite retry.
    receipt = capture(cfg, repository, at, reader_factory=reader_factory, stopped=stopped)
    if receipt['status'] in ('WAITING_FOR_SOURCE_LOCK','WAITING_FOR_PUBLICATION_FENCE'):
        job['attempts']-=1
        save(path,state)
        return dict(receipt,recheck=not job['fresh'])
    state["jobs"].pop(0)
    save(path, state)
    return dict(receipt, window_start_ns=str(at), recheck=not job["fresh"])


def history_step(cfg, repository, *, reader_factory=ElasticWindow, stopped=lambda: False, now_ns=None):
    job = cfg.body["history"]
    if job is None:
        raise RuntimeErrorCode("HISTORY_RANGE_REQUIRED")
    path = cfg.data / "history.json"
    state = read(path, dict(job=job, next_ns=job["start_ns"], attempts=0, complete=False,
        counts=dict(published=0,corrected=0,unchanged=0,discarded=0,discarded_requests=0,processed=0),receipts={},coverage_known=True))
    state.setdefault("coverage_known", "counts" in state or state["next_ns"]==job["start_ns"])
    if state.get("job") != job:
        raise RuntimeErrorCode("HISTORY_JOB_CHANGED_REPREPARE")
    if state["complete"] or int(state["next_ns"]) >= int(job["end_ns"]):
        state["complete"] = True
        save(path, state)
        counts=state.get("counts")
        return dict(status="COMPLETE_WITH_EXCEPTIONS" if not counts or counts["discarded"] or counts.get("discarded_requests",0) or not state["coverage_known"] else "COMPLETE",
            history_complete=True,counts=counts,coverage_known=state["coverage_known"])
    before = repository.source_status(cfg.scope)
    # The core cursor never jumps or rewinds. Initial catch-up is forward ingest;
    # a history job only revisits an explicit, already-covered finite interval.
    if int(before["next_ns"]) < int(job["end_ns"]):
        return dict(status="WAITING_FOR_COVERED_RANGE")
    if int(before["next_ns"]) + FIVE <= available_end(cfg, now_ns) or repository.select_work(cfg.scope):
        return dict(status="WAITING_FOR_LIVE_AND_ANALYSIS")
    if state["attempts"] >= 3:
        raise RuntimeErrorCode("HISTORY_WINDOW_ATTEMPTS_EXHAUSTED")
    state["attempts"] += 1
    save(path, state)
    at = int(state["next_ns"])
    receipt = capture(cfg, repository, at, history=True, reader_factory=reader_factory, stopped=stopped)
    if receipt['status'] in ('WAITING_FOR_SOURCE_LOCK','WAITING_FOR_PUBLICATION_FENCE'):
        state['attempts']-=1
        save(path,state)
        return receipt
    category={"PUBLISHED":"published","REPLAY_UNCHANGED":"unchanged","LATE_WINDOW_DISCARDED":"discarded"}.get(receipt["status"])
    if category is None:raise RuntimeErrorCode("HISTORY_RECEIPT_UNRECOGNIZED")
    counts=state.setdefault("counts",dict(published=0,corrected=0,unchanged=0,discarded=0,discarded_requests=0,processed=0))
    receipts=state.setdefault("receipts",{})
    if str(at) not in receipts:
        counts[category]+=1
        counts["processed"]+=1
        counts["corrected"]+=receipt.get("changed_behaviors",0)
        counts["discarded_requests"]+=receipt.get("late_requests",0)
        if state["attempts"]>1 and category=="unchanged":state["coverage_known"]=False
        receipts[str(at)]=category
    state.update(next_ns=str(at + FIVE), attempts=0, complete=at + FIVE >= int(job["end_ns"]))
    save(path, state)
    return dict(receipt, window_start_ns=str(at), history_complete=state["complete"],counts=counts,coverage_known=state["coverage_known"],
        completion_status=("COMPLETE_WITH_EXCEPTIONS" if counts["discarded"] or counts["discarded_requests"] or not state["coverage_known"] else "COMPLETE") if state["complete"] else None)


def work(lease):
    cfg = lease.cfg
    db = database(cfg)
    repository = Repository(db)
    lease.update(state="RUNNING")
    failures = 0
    try:
        while not lease.stop.is_set():
            try:
                lease.update(state="ANALYZING" if lease.role == "analysis" else "RECEIVING")
                if lease.role == "analysis":
                    receipt = run_one(repository, cfg.scope)
                elif lease.role == "history":
                    receipt = history_step(cfg, repository, stopped=lease.stop.is_set)
                else:
                    receipt = ingest_step(cfg, repository, stopped=lease.stop.is_set)
                failures = 0
                # Keep heartbeat records small and free of evidence/identity.
                safe = {k: v for k, v in receipt.items() if k in (
                    "status", "window_start_ns", "next_ns", "changed_behaviors", "late_requests",
                    "findings", "decisions", "recheck", "history_complete", "counts", "completion_status", "committed_at_ns", "coverage_known")}
                success={}
                if receipt["status"]=="ANALYSIS_COMMITTED":
                    success=dict(last_success_ns=time.time_ns(),last_ack_ns=receipt.get("committed_at_ns"))
                elif receipt["status"]=="PUBLISHED":success=dict(last_receive_ns=receipt.get("committed_at_ns"))
                waiting=receipt["status"] in ("IDLE","REFERENCE_REBUILD_REQUIRED") or receipt["status"].startswith("WAITING")
                lease.update(state="WAITING" if waiting else "RUNNING",last_result=safe,failure=None,retry=0,**success)
                if receipt["status"] == "COMPLETE" or receipt.get("history_complete"):
                    return receipt.get("completion_status",receipt["status"])
                if receipt["status"] in ("IDLE", "REFERENCE_REBUILD_REQUIRED") or receipt["status"].startswith("WAITING"):
                    lease.stop.wait(1)
            except StaleFence:
                # Re-read fences and work on the next bounded iteration.
                lease.stop.wait(.2)
            except Exception as exc:
                if lease.stop.is_set():
                    return "STOPPED"
                failures += 1
                if not retryable_source_failure(exc) or failures >= 3:
                    raise
                lease.update(state="WAITING", failure="SOURCE_RETRY", retry=failures)
                lease.stop.wait(min(2 ** failures, 8))
    finally:
        db.close()
    return "STOPPED"


def serve_app(app, host, port, stop, *, ready=lambda: None):
    from waitress import create_server, wasyncore
    server = create_server(app, host=host, port=port, threads=4, connection_limit=64,
                           channel_timeout=120, cleanup_interval=5, asyncore_loop_timeout=.2,
                           max_request_body_size=16384, outbuf_high_watermark=1_048_576)
    def close():
        stop.wait()
        server.task_dispatcher.shutdown(timeout=5)
        wasyncore.close_all(server._map if hasattr(server, "_map") else server.map)
    thread = threading.Thread(target=close, daemon=True)
    thread.start()
    try:
        ready()
        server.run()
    finally:
        stop.set()
        thread.join(10)


def web(lease):
    cfg = lease.cfg
    private = cfg.secrets()
    app = create_app(WebConfig(cfg.runtime["database_name"], cfg.instance, cfg.scope,
                               reviewer=cfg.body["reviewer"]),
                     private["database"], secret_key=private["web_secret"])
    access_control(app, cfg)
    @app.after_request
    def identify(response):
        response.headers["X-P24-Instance"] = cfg.instance
        return response
    serve_app(app, cfg.body["bind_host"], 5022, lease.stop,
              ready=lambda: lease.update(state="WEB_LISTENING", port=5022))


def access_control(app, cfg):
    """Local binding by default; explicit credentials for a network listener."""
    import hmac
    from flask import request, Response
    auth = cfg.secrets().get("web_auth")
    if auth is None:
        return
    @app.before_request
    def authenticate():
        if request.path == "/healthz":
            return
        offered = request.authorization
        if (offered is None or offered.type.lower() != "basic" or
                not hmac.compare_digest((offered.username or "").encode(), auth["username"].encode()) or
                not hmac.compare_digest((offered.password or "").encode(), auth["password"].encode())):
            return Response("Authentication required", status=401,
                            headers={"WWW-Authenticate": 'Basic realm="P24 UserID", charset="UTF-8"'})


def error_code(exc):
    value = str(exc)
    if isinstance(exc, (RuntimeErrorCode, StorageError)) and re.fullmatch(r"[A-Z0-9_]{1,96}", value):
        return value
    state = getattr(exc, "sqlstate", None)
    return "POSTGRESQL_" + state if state and re.fullmatch(r"[A-Z0-9]{5}", state) else "WORKER_OPERATION_FAILED"
