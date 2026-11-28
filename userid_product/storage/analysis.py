"""Storage-only causal snapshots, fenced result/summary publication and ACK.

No detection or baseline algorithm is implemented here. WP03 supplies versioned
summaries and contract-conforming findings computed from the returned snapshot.
"""
from copy import deepcopy
import time

from psycopg.types.json import Json
from compact_behavior.extract import canonical, digest
from contracts.userid import FEATURE_VERSION, IDENTITY_POLICY_VERSION
from contracts.userid.validate import validate_record
from userid_product.identity import scope
from . import StorageError, StaleFence
from .protocol import AnalysisSnapshot, FIVE, aligned, bounded_int, version


def reference_fingerprint(work):
    """Fingerprint the exact causal summary input vector, including unavailable rows."""
    return digest([work.source_scope,work.reference_start_ns,work.start_ns,work.summary_version,work.model_version,
        [(r["start_ns"],r["status"],r["source_window_revision"],r["summary_revision"],r["summary_hash"]) for r in work.references]])


def snapshot(repository, source_scope, start_ns, *, model_version, summary_version, reference_windows=12):
    scope(source_scope)
    start = aligned(start_ns)
    version(model_version)
    version(summary_version)
    bounded_int(reference_windows,0,repository.limits.reference_windows,"REFERENCE_LOOKBACK_BUDGET")
    conn = repository.conn
    with repository.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        repository.database.guard()
        source = conn.execute("SELECT * FROM userid.sources WHERE source_scope=%s",(source_scope,)).fetchone()
        window = conn.execute("SELECT * FROM userid.windows WHERE source_scope=%s AND start_ns=%s",(source_scope,start)).fetchone()
        if source is None or window is None or window["revision"] < 1:
            raise StorageError("PUBLISHED_WINDOW_REQUIRED")
        rows = conn.execute("""SELECT b.body FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
            WHERE r.source_scope=%s AND r.logical_window_ns=%s ORDER BY r.behavior_key LIMIT %s""",
            (source_scope,start,repository.limits.extraction.requests+1)).fetchall()
        if len(rows) > repository.limits.extraction.requests:
            raise StorageError("ANALYSIS_REQUEST_BUDGET")
        behaviors = tuple(r["body"] for r in rows)
        if len(canonical(behaviors).encode("utf-8")) > repository.limits.extraction.total_state_bytes:
            raise StorageError("ANALYSIS_SNAPSHOT_BYTES_BUDGET")
        reference_start = max(source["start_ns"],start-reference_windows*FIVE)
        references = conn.execute("""SELECT w.start_ns,w.revision AS source_window_revision,w.dirty_version,w.acked_version,
            a.summary_revision,a.summary_hash,a.summary,a.summary_version,a.model_version,a.source_window_revision AS analyzed_source_revision
            FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
            WHERE w.source_scope=%s AND w.start_ns>=%s AND w.start_ns<%s ORDER BY w.start_ns""",
            (source_scope,reference_start,start)).fetchall()
        projected = []
        reference_bytes = 0
        for row in references:
            status = ("MISSING" if row["summary_revision"] is None else
                      "DIRTY" if row["dirty_version"] != row["acked_version"] or row["analyzed_source_revision"] != row["source_window_revision"] else
                      "INCOMPATIBLE" if (row["summary_version"],row["model_version"]) != (summary_version,model_version) else "AVAILABLE")
            summary = row["summary"] if status == "AVAILABLE" else None
            reference_bytes += len(canonical(summary).encode("utf-8"))
            projected.append(dict(start_ns=str(row["start_ns"]),end_ns=str(row["start_ns"]+FIVE),
                status=status,summary_revision=row["summary_revision"],source_window_revision=row["source_window_revision"],
                summary_hash=row["summary_hash"],summary_version=row["summary_version"],model_version=row["model_version"],summary=summary))
        if reference_bytes > repository.limits.extraction.total_state_bytes:
            raise StorageError("REFERENCE_SNAPSHOT_BYTES_BUDGET")
        return AnalysisSnapshot(source_scope=source_scope,start_ns=str(start),end_ns=str(start+FIVE),
            source_epoch=source["source_epoch"],reference_epoch=source["reference_epoch"],source_window_revision=window["revision"],
            dirty_version=window["dirty_version"],model_version=model_version,summary_version=summary_version,
            capture_revision=window["capture_revision"],reference_start_ns=str(reference_start),
            requested_reference_windows=reference_windows,source_window=window["certificate"],
            behaviors=behaviors,references=tuple(projected))


def _findings(repository, work, findings):
    if not isinstance(findings,(list,tuple)) or len(findings)>repository.limits.findings:
        raise StorageError("FINDING_COUNT_BUDGET")
    if len(canonical(findings).encode("utf-8")) > repository.limits.result_bytes:
        raise StorageError("FINDING_BYTES_BUDGET")
    keys = set()
    witnesses = {}
    for finding in findings:
        validate_record(finding)
        if finding["record_type"] != "AnalysisResult":
            raise StorageError("ANALYSIS_RESULT_REQUIRED")
        if finding["finding_key"] in keys:
            raise StorageError("DUPLICATE_FINDING_KEY")
        keys.add(finding["finding_key"])
        expected = (work.source_scope,work.start_ns,work.end_ns,work.model_version,FEATURE_VERSION,IDENTITY_POLICY_VERSION,
                    work.source_epoch,work.reference_epoch,work.source_window_revision)
        actual = tuple(finding[k] for k in ("source_scope","window_start_ns","window_end_ns","model_version","feature_version",
                                            "identity_policy_version","source_epoch","reference_epoch","source_window_revision"))
        if actual != expected:
            raise StorageError("FINDING_SNAPSHOT_MISMATCH")
        if int(finding["reference"]["cutoff_ns"]) != int(work.start_ns):
            raise StorageError("REFERENCE_CUTOFF_MUST_MATCH_SNAPSHOT")
        reference = finding["reference"]
        if reference["basis"] == "PAST_DATA":
            available = sum(r["status"] == "AVAILABLE" for r in work.references)
            if reference["windows"] > available or reference["fingerprint"] != reference_fingerprint(work):
                raise StorageError("REFERENCE_NOT_IN_CAUSAL_SNAPSHOT")
        if finding["status"] in ("NORMAL","ANOMALY") and reference["basis"] == "UNAVAILABLE":
            raise StorageError("EVALUATED_RESULT_REQUIRES_REFERENCE")
        if finding["status"] in ("NORMAL","ANOMALY") and int(work.end_ns)>time.time_ns():
            raise StorageError("DECISION_WINDOW_NOT_CLOSED")
        for witness in finding["witnesses"]:
            pair = (witness["behavior_key"],witness["behavior_revision"])
            witnesses[pair] = None
    if len(witnesses)>repository.limits.extraction.requests:
        raise StorageError("WITNESS_COUNT_BUDGET")
    if witnesses:
        rows = repository.conn.execute("""SELECT b.behavior_key,r.revision,r.logical_window_ns,b.occurred_at_ns,b.actor_key,
            b.body#>>'{identity,status}' AS identity_status,b.body#>>'{identity,identity_as_of_ns}' AS identity_as_of_ns,
            b.body#>>'{features,actor_eligible}' AS actor_eligible,b.body#>>'{observations,attempt,kind}' AS attempt_kind FROM userid.behaviors b
            JOIN userid.requests r USING(source_scope,behavior_key) WHERE b.source_scope=%s AND b.behavior_key=ANY(%s)""",
            (work.source_scope,list({k for k,_ in witnesses}))).fetchall()
        current = {r["behavior_key"]:r for r in rows}
        for key,revision in witnesses:
            row = current.get(key)
            if row is None or row["revision"] != revision:
                raise StorageError("WITNESS_NOT_CURRENT_CAUSAL_EVIDENCE")
            evidence_time = row["occurred_at_ns"] if row["occurred_at_ns"] is not None else row["logical_window_ns"]
            if evidence_time>=int(work.end_ns):
                raise StorageError("WITNESS_NOT_CURRENT_CAUSAL_EVIDENCE")
        for finding in findings:
            if finding["status"] in ("NORMAL","ANOMALY") and any(current[w["behavior_key"]]["occurred_at_ns"] is None for w in finding["witnesses"]):
                raise StorageError("DECISION_WITNESS_OPERATION_UNAVAILABLE")
            if finding["entity_type"]!="ACTOR" or finding["status"] not in ("NORMAL","ANOMALY"):
                continue
            for witness in finding["witnesses"]:
                row = current[witness["behavior_key"]]
                if row["actor_key"]!=finding["actor_key"] or row["identity_status"]!="VALID" or row["identity_as_of_ns"] is None or row["occurred_at_ns"] is None or int(row["identity_as_of_ns"])>row["occurred_at_ns"]:
                    raise StorageError("WITNESS_ACTOR_ATTRIBUTION_INVALID")
                expected_attempt = {"access_denied_attempts":"ACCESS_DENIED","rate_limit_rejections":"RATE_LIMIT"}.get(finding["method"])
                if expected_attempt:
                    if row["attempt_kind"]!=expected_attempt:
                        raise StorageError("WITNESS_ATTEMPT_KIND_MISMATCH")
                elif row["actor_eligible"]!="true":
                    raise StorageError("WITNESS_ACTOR_NOT_ELIGIBLE")


def commit(repository, work, summary, findings, *, fault=None):
    if not isinstance(work,AnalysisSnapshot):
        raise StorageError("ANALYSIS_SNAPSHOT_REQUIRED")
    if not isinstance(summary,dict) or len(canonical(summary).encode("utf-8"))>repository.limits.summary_bytes:
        raise StorageError("SUMMARY_BYTES_BUDGET")
    conn = repository.conn
    now = time.time_ns()
    with repository.transaction():
        source = repository._lock(work.source_scope)
        window = conn.execute("SELECT * FROM userid.windows WHERE source_scope=%s AND start_ns=%s FOR UPDATE", (work.source_scope,int(work.start_ns))).fetchone()
        if window is None or (source["source_epoch"],source["reference_epoch"],window["revision"],window["dirty_version"]) != work.fence or window["capture_revision"] != work.capture_revision:
            raise StaleFence("ANALYSIS_SOURCE_REFERENCE_OR_DIRTY_FENCE_CHANGED")
        if window["acked_version"] == work.dirty_version:
            raise StaleFence("ANALYSIS_SNAPSHOT_ALREADY_ACKED")
        references = conn.execute("""SELECT w.start_ns,w.revision,w.dirty_version,w.acked_version,
            a.summary_revision,a.summary_hash,a.summary_version,a.model_version,a.source_window_revision
            FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
            WHERE w.source_scope=%s AND w.start_ns>=%s AND w.start_ns<%s ORDER BY w.start_ns""",
            (work.source_scope,int(work.reference_start_ns),int(work.start_ns))).fetchall()
        if len(references)!=len(work.references):
            raise StorageError("REFERENCE_SNAPSHOT_MUTATED")
        for actual,supplied in zip(references,work.references):
            status = ("MISSING" if actual["summary_revision"] is None else
                "DIRTY" if actual["dirty_version"]!=actual["acked_version"] or actual["source_window_revision"]!=actual["revision"] else
                "INCOMPATIBLE" if (actual["summary_version"],actual["model_version"])!=(work.summary_version,work.model_version) else "AVAILABLE")
            if (str(actual["start_ns"]),actual["revision"],actual["summary_revision"],actual["summary_hash"],status)!=(
                    supplied["start_ns"],supplied["source_window_revision"],supplied["summary_revision"],supplied["summary_hash"],supplied["status"]):
                raise StorageError("REFERENCE_SNAPSHOT_MUTATED")
            if status=="AVAILABLE" and digest([work.summary_version,work.model_version,supplied["summary"]])!=actual["summary_hash"]:
                raise StorageError("REFERENCE_SNAPSHOT_MUTATED")
        _findings(repository,work,findings)
        previous = conn.execute("SELECT * FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s", (work.source_scope,int(work.start_ns))).fetchone()
        revision = previous["revision"]+1 if previous else 1
        summary_hash = digest([work.summary_version,work.model_version,summary])
        summary_changed = previous is None or summary_hash != previous["summary_hash"]
        summary_revision = previous["summary_revision"]+int(summary_changed) if previous else 1
        values = (work.source_scope,int(work.start_ns),revision,summary_revision,summary_hash,Json(summary),work.summary_version,
                  work.model_version,work.source_epoch,work.reference_epoch,work.source_window_revision,now)
        conn.execute("""INSERT INTO userid.analysis_windows VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(source_scope,start_ns) DO UPDATE SET revision=excluded.revision,summary_revision=excluded.summary_revision,
            summary_hash=excluded.summary_hash,summary=excluded.summary,summary_version=excluded.summary_version,
            model_version=excluded.model_version,source_epoch=excluded.source_epoch,reference_epoch=excluded.reference_epoch,
            source_window_revision=excluded.source_window_revision,analyzed_at_ns=excluded.analyzed_at_ns""",values)
        history = dict(revision=revision,summary_revision=summary_revision,summary=summary,summary_version=work.summary_version,
                       model_version=work.model_version,source_epoch=work.source_epoch,reference_epoch=work.reference_epoch,
                       source_window_revision=work.source_window_revision,analyzed_at_ns=str(now))
        conn.execute("INSERT INTO userid.analysis_history VALUES(%s,%s,%s,%s)", (work.source_scope,int(work.start_ns),revision,Json(history)))
        conn.execute("DELETE FROM userid.analysis_dependencies WHERE source_scope=%s AND consumer_window_ns=%s",(work.source_scope,int(work.start_ns)))
        with conn.cursor() as cursor:
            cursor.executemany("INSERT INTO userid.analysis_dependencies VALUES(%s,%s,%s,%s)",
                [(work.source_scope,int(work.start_ns),int(r["start_ns"]),r["summary_revision"]) for r in work.references])
        repository._fault(fault,"after_summary")
        existing = {r["finding_key"]:r for r in conn.execute("SELECT * FROM userid.findings WHERE source_scope=%s AND window_ns=%s",(work.source_scope,int(work.start_ns))).fetchall()}
        conn.execute("UPDATE userid.findings SET is_current=false WHERE source_scope=%s AND window_ns=%s",(work.source_scope,int(work.start_ns)))
        for finding in findings:
            value = deepcopy(finding)
            signature = digest({k:v for k,v in value.items() if k not in ("finding_revision","analyzed_at_ns")})
            old = existing.get(value["finding_key"])
            finding_revision = old["revision"]+int(signature!=old["content_hash"]) if old else 1
            value["finding_revision"] = finding_revision
            if old and signature==old["content_hash"]:
                value = old["body"]
            conn.execute("""INSERT INTO userid.findings VALUES(%s,%s,%s,%s,%s,%s,true)
                ON CONFLICT(source_scope,finding_key) DO UPDATE SET revision=excluded.revision,content_hash=excluded.content_hash,
                body=excluded.body,is_current=true WHERE userid.findings.window_ns=excluded.window_ns""",
                (work.source_scope,value["finding_key"],int(work.start_ns),finding_revision,signature,Json(value)))
            if conn.execute("SELECT window_ns FROM userid.findings WHERE source_scope=%s AND finding_key=%s", (work.source_scope,value["finding_key"])).fetchone()["window_ns"] != int(work.start_ns):
                raise StorageError("FINDING_KEY_WINDOW_COLLISION")
            conn.execute("INSERT INTO userid.finding_history VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",(work.source_scope,value["finding_key"],finding_revision,Json(value)))
        repository._fault(fault,"after_findings")
        if summary_changed:
            repository._invalidate(work.source_scope,{int(work.start_ns)},reference_only=True)
            conn.execute("UPDATE userid.sources SET reference_epoch=reference_epoch+1 WHERE source_scope=%s",(work.source_scope,))
        repository._fault(fault,"before_ack")
        conn.execute("UPDATE userid.windows SET acked_version=%s WHERE source_scope=%s AND start_ns=%s",(work.dirty_version,work.source_scope,int(work.start_ns)))
        repository._fault(fault,"before_commit")
    return dict(status="ANALYSIS_COMMITTED",analysis_revision=revision,summary_revision=summary_revision,findings=len(findings),acked_version=work.dirty_version)
