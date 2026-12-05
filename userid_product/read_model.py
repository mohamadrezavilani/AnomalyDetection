"""CR-005 read projections, updated in the caller's source-locked transaction.

The projection never evaluates a detector and never changes an AnalysisResult.
An installation without migration 003 can keep writing WP03 data; HTTP reads
require that migration and explicitly report incomplete backfill.
"""
from collections import defaultdict
from psycopg.types.json import Json
from compact_behavior.extract import digest
from compact_behavior.inquiry import ROUTES
from .storage import StorageError

VERSION="userid-read-model-2"
MAX_WINDOW_FINDINGS=50_000


def installed(conn):
    return conn.execute("SELECT to_regclass('userid.case_index') AS name").fetchone()["name"] is not None


def case_key(source_scope,finding):
    return digest(["userid-case-1",source_scope,finding["window_start_ns"],finding["entity_type"],
                   finding["entity_key"],finding["model_version"]])


def services(finding):
    if finding["service_key"]:return [finding["service_key"]]
    dim=finding["dimension"] or ""
    if finding["method"] in ("repeated_target","target_diversity","long_target_enumeration"):
        service,sep,axis=dim.rpartition("::")
        if sep and axis in dict(ROUTES.get(service,())):return [service]
    if finding["method"] in ("peer_actor_rate","access_denied_attempts","rate_limit_rejections") and dim:return [dim]
    return []


def state(current,confirmed,dismissed):
    if not current:return "ARCHIVED"
    if dismissed==current:return "RESOLVED"
    if confirmed+dismissed==current:return "ACKNOWLEDGED"
    return "ACTIVE"


def advance(conn,scope):
    conn.execute("""INSERT INTO userid.read_epochs VALUES(%s,1)
        ON CONFLICT(source_scope) DO UPDATE SET epoch=userid.read_epochs.epoch+1""",(scope,))


def _identity(conn,scope,finding):
    out=dict(status="MISSING",kind="UNDETERMINED",user_id=None,actor_key=finding["actor_key"])
    if finding["entity_type"]!="ACTOR":return out
    for w in finding["witnesses"][:4]:
        row=conn.execute("""SELECT body->'identity' AS identity FROM userid.behavior_history
            WHERE source_scope=%s AND behavior_key=%s AND revision=%s""",
            (scope,w["behavior_key"],w["behavior_revision"])).fetchone()
        if row and row["identity"]["actor_key"]==finding["actor_key"]:
            i=row["identity"]
            return {k:i[k] for k in out}
    return out


def _project_case(conn,scope,start,analysis_revision,ck,rows):
    current=[r for r in rows if r["is_current"] and r["body"]["status"]=="ANOMALY"]
    eligible=[r for r in current if r["verdict"]!="DISMISSED"]
    eligible.sort(key=lambda r:(r["verdict"]!="CONFIRMED",r["finding_key"]))
    first=(eligible or current or rows)[0]["body"]
    confirmed=sum(r["verdict"]=="CONFIRMED" for r in current)
    dismissed=sum(r["verdict"]=="DISMISSED" for r in current)
    found_services=sorted({s for r in eligible for s in services(r["body"])})
    preview={k:first[k] for k in ("method","observed","threshold","reason_code","service_key","dimension","details")}
    ident=_identity(conn,scope,first)
    values=(scope,ck,start,first["entity_type"],first["entity_key"],first["actor_key"],first["model_version"],analysis_revision,
            len(current),len(rows),confirmed,dismissed,state(len(current),confirmed,dismissed),Json(preview),Json(ident),
            found_services,int(first["analyzed_at_ns"]))
    conn.execute("""INSERT INTO userid.case_index VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT(source_scope,case_key) DO UPDATE SET analysis_revision=excluded.analysis_revision,
        current_count=excluded.current_count,total_count=excluded.total_count,confirmed_count=excluded.confirmed_count,
        dismissed_count=excluded.dismissed_count,review_state=excluded.review_state,preview=excluded.preview,
        identity=excluded.identity,services=excluded.services,updated_at_ns=excluded.updated_at_ns""",values)
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO userid.case_findings VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
                        [(scope,ck,r["finding_key"]) for r in rows])
    conn.execute("DELETE FROM userid.case_services WHERE source_scope=%s AND case_key=%s",(scope,ck))
    if found_services:
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO userid.case_services VALUES(%s,%s,%s,%s)",[(scope,s,start,ck) for s in found_services])


def project_window(conn,scope,start,analysis_revision):
    if not installed(conn):return
    records=conn.execute("""SELECT f.finding_key,f.body,f.is_current,v.verdict
        FROM userid.findings f LEFT JOIN LATERAL (
            SELECT verdict FROM userid.feedback v WHERE v.source_scope=f.source_scope AND v.finding_key=f.finding_key
            AND v.finding_revision=f.revision ORDER BY feedback_id DESC LIMIT 1) v ON true
        WHERE f.source_scope=%s AND f.window_ns=%s ORDER BY f.finding_key LIMIT %s""",
        (scope,start,MAX_WINDOW_FINDINGS+1)).fetchall()
    if len(records)>MAX_WINDOW_FINDINGS:raise StorageError("READ_MODEL_WINDOW_BUDGET")
    grouped=defaultdict(list)
    for row in records:
        f=row["body"]
        # Retain a previously anomalous finding that was later revised NORMAL.
        old=conn.execute("SELECT case_key FROM userid.case_findings WHERE source_scope=%s AND finding_key=%s",
                         (scope,row["finding_key"])).fetchone() if f["status"]!="ANOMALY" else None
        if f["status"]!="ANOMALY" and old is None:continue
        grouped[old["case_key"] if old else case_key(scope,f)].append(row)
    for ck,rows in grouped.items():
        _project_case(conn,scope,start,analysis_revision,ck,rows)
    conn.execute("""INSERT INTO userid.case_projection_windows VALUES(%s,%s,%s,2)
        ON CONFLICT(source_scope,window_ns) DO UPDATE SET analysis_revision=excluded.analysis_revision,projection_version=2""",(scope,start,analysis_revision))
    advance(conn,scope)


def feedback_changed(conn,scope,key,revision,before,after):
    if not installed(conn):return
    row=conn.execute("""SELECT c.case_key,c.window_ns,c.analysis_revision,c.current_count,c.confirmed_count,c.dismissed_count,f.revision,f.is_current,f.body->>'status' AS status
        FROM userid.case_findings m JOIN userid.case_index c USING(source_scope,case_key)
        JOIN userid.findings f USING(source_scope,finding_key) WHERE m.source_scope=%s AND m.finding_key=%s""",(scope,key)).fetchone()
    if row and row["is_current"] and row["status"]=="ANOMALY" and row["revision"]==revision:
        records=conn.execute("""SELECT f.finding_key,f.body,f.is_current,v.verdict
            FROM userid.case_findings m JOIN userid.findings f USING(source_scope,finding_key)
            LEFT JOIN LATERAL(SELECT verdict FROM userid.feedback v WHERE v.source_scope=f.source_scope
                AND v.finding_key=f.finding_key AND v.finding_revision=f.revision ORDER BY feedback_id DESC LIMIT 1) v ON true
            WHERE m.source_scope=%s AND m.case_key=%s ORDER BY f.finding_key LIMIT %s""",
            (scope,row['case_key'],MAX_WINDOW_FINDINGS+1)).fetchall()
        if len(records)>MAX_WINDOW_FINDINGS:raise StorageError('READ_MODEL_WINDOW_BUDGET')
        _project_case(conn,scope,row['window_ns'],row['analysis_revision'],row['case_key'],records)
    advance(conn,scope)


def rebuild(repository,scope,*,after_ns=None,limit=20):
    from .storage.protocol import bounded_int
    bounded_int(limit,1,200,"READ_MODEL_BATCH_BUDGET")
    with repository.transaction():
        repository._lock(scope)
        if not installed(repository.conn):raise StorageError("READ_MODEL_MIGRATION_REQUIRED")
        rows=repository.conn.execute("""SELECT start_ns,revision FROM userid.analysis_windows
            WHERE source_scope=%s AND start_ns>%s ORDER BY start_ns LIMIT %s""",(scope,-1 if after_ns is None else int(after_ns),limit)).fetchall()
        for r in rows:project_window(repository.conn,scope,r["start_ns"],r["revision"])
    return dict(windows=len(rows),after_ns=str(rows[-1]["start_ns"]) if rows else after_ns)
