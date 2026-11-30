"""Storage-only causal snapshots, fenced result/summary publication and ACK.

No detection or baseline algorithm is implemented here. WP03 supplies versioned
summaries and contract-conforming findings computed from the returned snapshot.
"""
from copy import deepcopy
import time
import uuid

from psycopg.types.json import Json
from compact_behavior.extract import canonical, digest
from contracts.userid import FEATURE_VERSION, IDENTITY_POLICY_VERSION
from contracts.userid.validate import validate_record
from userid_product.identity import scope
from . import StorageError, StaleFence
from .protocol import AnalysisSnapshot, FIVE, aligned, bounded_int, version


def behavior_manifest(behaviors):
    """Exact immutable input vector, including the complete DTO contents."""
    return tuple(sorted((b["behavior_key"], b["revision"], digest(b)) for b in behaviors))


def reference_fingerprint(work):
    """Fingerprint the exact causal summary input vector, including unavailable rows."""
    return digest([work.source_scope,work.reference_start_ns,work.start_ns,work.summary_version,work.model_version,
        [(r["start_ns"],r["status"],r["source_window_revision"],r["summary_revision"],r["summary_hash"]) for r in work.references]])


def summary_digest(summary_version,model_version,summary):
    return digest([summary_version,model_version,{k:v for k,v in summary.items() if k!='analysis_receipt'}])


class ReadBudget:
    """Check each row before retaining it; named cursors retain only a bounded page."""
    def __init__(self, byte_limit, row_limit, code):
        self.limit=byte_limit;self.rows_limit=row_limit;self.code=code;self.bytes=0;self.rows=0
    def add(self,value):
        self.rows+=1
        if self.rows>self.rows_limit:raise StorageError(self.code+"_ROWS_BUDGET")
        self.bytes+=len(canonical(value).encode("utf-8"))
        if self.bytes>self.limit:raise StorageError(self.code+"_BYTES_BUDGET")


def streamed(repository,sql,params):
    with repository.conn.cursor(name="userid_read_"+uuid.uuid4().hex) as cursor:
        cursor.itersize=16
        cursor.execute(sql,params)
        yield from cursor


def _reference_entities(repository,source_scope,projected,actor_keys,budget):
    available={int(r["start_ns"]):r for r in projected if r["status"]=="AVAILABLE"}
    for r in available.values():r["entities"]={}
    if not available:return
    count=0
    for row in streamed(repository,"""SELECT start_ns,entity_id,body,body_hash FROM userid.analysis_entities
        WHERE source_scope=%s AND start_ns=ANY(%s)
        AND (entity_id NOT LIKE 'ACTOR:%%' OR entity_id=ANY(%s)) ORDER BY start_ns,entity_id LIMIT %s""",
        (source_scope,list(available),["ACTOR:"+k for k in actor_keys],repository.limits.entity_rows+1)):
        count+=1
        if count>repository.limits.entity_rows:raise StorageError("REFERENCE_ENTITY_ROWS_BUDGET")
        budget.add(row["body"])
        if digest(row["body"])!=row["body_hash"]:raise StorageError("REFERENCE_ENTITY_HASH_MISMATCH")
        available[row["start_ns"]]["entities"][row["entity_id"]]=row["body"]


def snapshot(repository, source_scope, start_ns, *, model_version, summary_version, reference_windows=12, include_entities=False,analysis_policy=None):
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
        input_budget=ReadBudget(repository.limits.extraction.total_state_bytes,repository.limits.extraction.requests,"ANALYSIS_SNAPSHOT")
        inputs=[]
        for row in streamed(repository,"""SELECT b.body FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
            WHERE r.source_scope=%s AND r.logical_window_ns=%s ORDER BY r.behavior_key LIMIT %s""",
            (source_scope,start,repository.limits.extraction.requests+1)):
            input_budget.add(row["body"]);inputs.append(row["body"])
        behaviors=tuple(inputs)
        reference_start = max(source["start_ns"],start-reference_windows*FIVE)
        from .projection import object_sql,META
        summary_column=object_sql('a.summary',META)+' AS summary' if analysis_policy is not None else 'a.summary'
        references = streamed(repository,"""SELECT w.start_ns,w.revision AS source_window_revision,w.dirty_version,w.acked_version,
            a.summary_revision,a.summary_hash,"""+summary_column+""",a.summary_version,a.model_version,a.source_window_revision AS analyzed_source_revision
            FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
            WHERE w.source_scope=%s AND w.start_ns>=%s AND w.start_ns<%s ORDER BY w.start_ns""",
            (source_scope,reference_start,start))
        projected = []
        reference_budget=ReadBudget(repository.limits.extraction.total_state_bytes,repository.limits.entity_rows+reference_windows,"REFERENCE_SNAPSHOT")
        actor_keys=sorted({b["identity"]["actor_key"] for b in behaviors if b["identity"]["actor_key"] is not None})
        for row in references:
            status = ("MISSING" if row["summary_revision"] is None else
                      "DIRTY" if row["dirty_version"] != row["acked_version"] or row["analyzed_source_revision"] != row["source_window_revision"] else
                      "INCOMPATIBLE" if (row["summary_version"],row["model_version"]) != (summary_version,model_version) else "AVAILABLE")
            summary = row["summary"] if status == "AVAILABLE" else None
            reference_budget.add(summary)
            projected.append(dict(start_ns=str(row["start_ns"]),end_ns=str(row["start_ns"]+FIVE),
                status=status,summary_revision=row["summary_revision"],source_window_revision=row["source_window_revision"],
                summary_hash=row["summary_hash"],summary_version=row["summary_version"],model_version=row["model_version"],summary=summary))
        if include_entities and analysis_policy is None:_reference_entities(repository,source_scope,projected,actor_keys,reference_budget)
        work=AnalysisSnapshot(source_scope=source_scope,start_ns=str(start),end_ns=str(start+FIVE),
            source_epoch=source["source_epoch"],reference_epoch=source["reference_epoch"],source_window_revision=window["revision"],
            dirty_version=window["dirty_version"],model_version=model_version,summary_version=summary_version,
            capture_revision=window["capture_revision"],reference_start_ns=str(reference_start),
            requested_reference_windows=reference_windows,source_window=window["certificate"],
            behaviors=behaviors,references=tuple(projected),include_entities=include_entities,
            behavior_manifest=behavior_manifest(behaviors),
            read_stats=(input_budget.rows,input_budget.bytes,reference_budget.rows,reference_budget.bytes,4+int(include_entities and any(r["status"]=="AVAILABLE" for r in projected))),
            quarantined_records=sum(window["quarantine"].values()))
        if analysis_policy is not None:
            from .projection import read
            return read(repository,work,analysis_policy,reference_budget)
        return work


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
        coverage=finding["details"].get("coverage_evidence")
        if coverage:
            candidates=[b for b in work.behaviors if b["features"]["service_eligible"] and (finding["method"]=="service_population" or b["service_key"]==finding["service_key"])]
            if candidates:raise StorageError("COVERAGE_EVIDENCE_CANNOT_PROVE_ZERO")
        if coverage and (coverage["certificate_hash"]!=digest(work.source_window)
                or coverage["capture_revision"]!=work.capture_revision or not work.source_window["complete"] or work.quarantined_records):
            raise StorageError("COVERAGE_EVIDENCE_NOT_CURRENT")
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
        rows = repository.conn.execute("""SELECT b.behavior_key,r.revision,r.logical_window_ns,b.occurred_at_ns,b.actor_key,b.body,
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
            if finding["status"] in ("NORMAL","ANOMALY"):
                from userid_product.evidence import applicability
                if any(applicability(finding,current[w["behavior_key"]]["body"])[0]!="MATCHES_SIGNAL" for w in finding["witnesses"]):
                    raise StorageError("WITNESS_DOES_NOT_SUBSTANTIATE_SIGNAL")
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
                    from userid_product.eligibility import TARGET_METHODS,requested_target
                    if finding["method"] not in TARGET_METHODS or not requested_target(row["body"]):
                        raise StorageError("WITNESS_ACTOR_NOT_ELIGIBLE")


def commit(repository, work, summary, findings, *, entities=None, fault=None):
    if not isinstance(work,AnalysisSnapshot):
        raise StorageError("ANALYSIS_SNAPSHOT_REQUIRED")
    if aligned(work.start_ns)+FIVE != aligned(work.end_ns):
        raise StorageError("ANALYSIS_WINDOW_MISMATCH")
    if not isinstance(summary,dict) or len(canonical(summary).encode("utf-8"))>repository.limits.summary_bytes:
        raise StorageError("SUMMARY_BYTES_BUDGET")
    if entities is not None:
        if not isinstance(entities,dict) or len(entities)>repository.limits.entity_rows:
            raise StorageError("SUMMARY_ENTITY_ROWS_BUDGET")
        if len(canonical(entities).encode("utf-8"))>repository.limits.entity_bytes:
            raise StorageError("SUMMARY_ENTITY_BYTES_BUDGET")
        from userid_product.analysis.summary import entities_digest
        if summary.get("entity_count")!=len(entities) or summary.get("entities_digest")!=entities_digest(entities):
            raise StorageError("SUMMARY_ENTITY_MANIFEST_MISMATCH")
        for eid,body in entities.items():
            if (not isinstance(eid,str) or not isinstance(body,dict) or body.get("kind") not in ("ACTOR","SERVICE","NETWORK")
                    or eid!=body["kind"]+":"+str(body.get("key")) or len(eid)>200):
                raise StorageError("SUMMARY_ENTITY_INVALID")
    elif "entities_digest" in summary:
        raise StorageError("SUMMARY_ENTITIES_REQUIRED")
    # Hash supplied immutable reference content before taking the source lock.
    if work.projection_digest is not None:
        from .projection import issued_here
        if not issued_here(work):raise StorageError("REFERENCE_ENTITY_SNAPSHOT_MUTATED")
    supplied_summary_hashes={r["start_ns"]:summary_digest(work.summary_version,work.model_version,r["summary"]) for r in work.references if r["status"]=="AVAILABLE" and not r.get('projected')}
    supplied_entity_hashes={(int(r["start_ns"]),eid):r['entity_source_hashes'][eid] if r.get('projected') else digest(body) for r in work.references if r["status"]=="AVAILABLE"
        for eid,body in r.get("entities",{}).items()} if work.include_entities else {}
    conn = repository.conn
    now = time.time_ns()
    lock_started=time.perf_counter()
    with repository.transaction():
        source = repository._lock(work.source_scope)
        acquired=time.perf_counter()
        window = conn.execute("SELECT * FROM userid.windows WHERE source_scope=%s AND start_ns=%s FOR UPDATE", (work.source_scope,int(work.start_ns))).fetchone()
        if window is None or (window["revision"],window["dirty_version"]) != (work.source_window_revision,work.dirty_version) or window["capture_revision"] != work.capture_revision:
            raise StaleFence("ANALYSIS_SOURCE_REFERENCE_OR_DIRTY_FENCE_CHANGED")
        if not 0<=work.source_epoch<=source["source_epoch"] or not 0<=work.reference_epoch<=source["reference_epoch"]:
            raise StaleFence("ANALYSIS_EPOCH_PROVENANCE_INVALID")
        if window["acked_version"] == work.dirty_version:
            raise StaleFence("ANALYSIS_SNAPSHOT_ALREADY_ACKED")
        # Hash raw canonical JSON on the server: exact input integrity without
        # transferring/re-decoding the complete Behavior corpus under the lock.
        actual=[]
        for row in streamed(repository,"""SELECT b.behavior_key,r.revision,
            encode(sha256(convert_to(b.body::text,'UTF8')),'hex') AS body_hash
            FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
            WHERE r.source_scope=%s AND r.logical_window_ns=%s ORDER BY r.behavior_key LIMIT %s""",
            (work.source_scope,int(work.start_ns),repository.limits.extraction.requests+1)):
            if len(actual)>=repository.limits.extraction.requests:raise StorageError("ANALYSIS_REQUEST_BUDGET")
            actual.append((row["behavior_key"],row["revision"],row["body_hash"]))
        if behavior_manifest(work.behaviors)!=work.behavior_manifest or tuple(actual)!=work.behavior_manifest:
            raise StorageError("ANALYSIS_BEHAVIOR_SNAPSHOT_MUTATED")
        if work.quarantined_records!=sum(window["quarantine"].values()):raise StorageError("ANALYSIS_SOURCE_COVERAGE_MUTATED")
        if canonical(work.source_window)!=canonical(window["certificate"]):
            raise StorageError("ANALYSIS_SOURCE_CERTIFICATE_MUTATED")
        from userid_product.analysis.policy import SUMMARY_VERSION
        if work.summary_version==SUMMARY_VERSION:
            from userid_product.analysis.receipt import certificate
            if summary.get("analysis_receipt")!=certificate(work,summary,entities,findings):
                raise StorageError("ANALYSIS_INPUT_RECEIPT_MISMATCH")
        references = conn.execute("""SELECT w.start_ns,w.revision,w.dirty_version,w.acked_version,
            a.summary_revision,a.summary_hash,a.summary_version,a.model_version,a.source_window_revision
            FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
            WHERE w.source_scope=%s AND w.start_ns>=%s AND w.start_ns<%s ORDER BY w.start_ns""",
            (work.source_scope,int(work.reference_start_ns),int(work.start_ns))).fetchall()
        if len(references)!=len(work.references):
            raise StaleFence("REFERENCE_SNAPSHOT_MUTATED")
        for actual,supplied in zip(references,work.references):
            status = ("MISSING" if actual["summary_revision"] is None else
                "DIRTY" if actual["dirty_version"]!=actual["acked_version"] or actual["source_window_revision"]!=actual["revision"] else
                "INCOMPATIBLE" if (actual["summary_version"],actual["model_version"])!=(work.summary_version,work.model_version) else "AVAILABLE")
            if (str(actual["start_ns"]),actual["revision"],actual["summary_revision"],actual["summary_hash"],status)!=(
                    supplied["start_ns"],supplied["source_window_revision"],supplied["summary_revision"],supplied["summary_hash"],supplied["status"]):
                raise StaleFence("REFERENCE_SNAPSHOT_MUTATED")
            if status=="AVAILABLE" and not supplied.get('projected') and supplied_summary_hashes[supplied["start_ns"]]!=actual["summary_hash"]:
                raise StaleFence("REFERENCE_SNAPSHOT_MUTATED")
        if work.include_entities:
            actor_keys=sorted({b["identity"]["actor_key"] for b in work.behaviors if b["identity"]["actor_key"] is not None})
            starts=[int(r["start_ns"]) for r in work.references if r["status"]=="AVAILABLE" and (not r.get('projected') or r.get('entities'))]
            hashes={}
            if work.projection_digest is not None:
                pairs=sorted(supplied_entity_hashes)
                hash_sql="""SELECT start_ns,entity_id,body_hash FROM userid.analysis_entities WHERE source_scope=%s
                    AND (start_ns,entity_id) IN (SELECT * FROM unnest(%s::bigint[],%s::text[])) ORDER BY start_ns,entity_id"""
                hash_params=(work.source_scope,[p[0] for p in pairs],[p[1] for p in pairs])
            else:
                hash_sql="""SELECT start_ns,entity_id,body_hash
                FROM userid.analysis_entities WHERE source_scope=%s AND start_ns=ANY(%s)
                AND (entity_id NOT LIKE 'ACTOR:%%' OR entity_id=ANY(%s)) ORDER BY start_ns,entity_id LIMIT %s"""
                hash_params=(work.source_scope,starts,["ACTOR:"+k for k in actor_keys],repository.limits.entity_rows+1)
            for row in streamed(repository,hash_sql,hash_params):
                if len(hashes)>=repository.limits.entity_rows:raise StorageError("REFERENCE_ENTITY_ROWS_BUDGET")
                hashes[(row["start_ns"],row["entity_id"])]=row["body_hash"]
            if hashes!=supplied_entity_hashes:raise StorageError("REFERENCE_ENTITY_SNAPSHOT_MUTATED")
        if work.actor_references is not None:work.actor_references.validate_database(repository)
        _findings(repository,work,findings)
        previous = conn.execute("SELECT * FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s", (work.source_scope,int(work.start_ns))).fetchone()
        revision = previous["revision"]+1 if previous else 1
        summary_hash = summary_digest(work.summary_version,work.model_version,summary)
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
        history["references"]=[{k:r[k] for k in ("start_ns","status","summary_revision","summary_hash","source_window_revision")} for r in work.references]
        history["reference_fingerprint"]=reference_fingerprint(work)
        history["behavior_count"]=len(work.behavior_manifest)
        history["behavior_fingerprint"]=digest(work.behavior_manifest)
        conn.execute("INSERT INTO userid.analysis_history VALUES(%s,%s,%s,%s)", (work.source_scope,int(work.start_ns),revision,Json(history)))
        conn.execute("DELETE FROM userid.analysis_entities WHERE source_scope=%s AND start_ns=%s",(work.source_scope,int(work.start_ns)))
        if entities:
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO userid.analysis_entities VALUES(%s,%s,%s,%s,%s,%s)",
                    [(work.source_scope,int(work.start_ns),eid,summary_revision,Json(body),digest(body)) for eid,body in sorted(entities.items())])
                cursor.executemany("INSERT INTO userid.analysis_entity_history VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    [(work.source_scope,int(work.start_ns),summary_revision,eid,Json(body),digest(body)) for eid,body in sorted(entities.items())])
        repository._fault(fault,"after_entities")
        conn.execute("DELETE FROM userid.analysis_dependencies WHERE source_scope=%s AND consumer_window_ns=%s",(work.source_scope,int(work.start_ns)))
        with conn.cursor() as cursor:
            cursor.executemany("INSERT INTO userid.analysis_dependencies VALUES(%s,%s,%s,%s)",
                [(work.source_scope,int(work.start_ns),int(r["start_ns"]),r["summary_revision"]) for r in work.references])
        repository._fault(fault,"after_summary")
        existing = {r["finding_key"]:r for r in conn.execute("SELECT * FROM userid.findings WHERE source_scope=%s AND window_ns=%s",(work.source_scope,int(work.start_ns))).fetchall()}
        conn.execute("UPDATE userid.findings SET is_current=false WHERE source_scope=%s AND window_ns=%s",(work.source_scope,int(work.start_ns)))
        for finding in findings:
            value = deepcopy(finding)
            signature = digest({k:v for k,v in value.items() if k not in
                ("finding_revision","analyzed_at_ns","source_epoch","reference_epoch")})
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
        from userid_product.read_model import project_window
        project_window(conn,work.source_scope,int(work.start_ns),revision)
        repository._fault(fault,"after_case_projection")
        if summary_changed:
            repository._invalidate(work.source_scope,{int(work.start_ns)},reference_only=True)
            conn.execute("UPDATE userid.sources SET reference_epoch=reference_epoch+1 WHERE source_scope=%s",(work.source_scope,))
        repository._fault(fault,"before_ack")
        conn.execute("UPDATE userid.windows SET acked_version=%s,dirty_since_ns=NULL WHERE source_scope=%s AND start_ns=%s",(work.dirty_version,work.source_scope,int(work.start_ns)))
        repository._fault(fault,"before_commit")
    lock_released=time.perf_counter()
    from .observations import record
    committed=record(repository,work.source_scope,[(int(work.start_ns),work.source_window_revision)],analysis_revision=revision)
    return dict(status="ANALYSIS_COMMITTED",analysis_revision=revision,summary_revision=summary_revision,
        findings=len(findings),acked_version=work.dirty_version,committed_at_ns=str(committed) if committed else None,
        lock_seconds=lock_released-acquired,lock_wait_seconds=acquired-lock_started,read_stats=work.read_stats)
