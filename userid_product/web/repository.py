"""Bounded repeatable-read API; atomic optimistic reviews use the source lock."""
from contextlib import contextmanager
from dataclasses import asdict
import re
import time

from psycopg.types.json import Json
from compact_behavior.extract import digest
from contracts.userid.validate import validate_record
from userid_product.storage import Database,Repository
from userid_product.storage.protocol import FIVE
from userid_product import read_model
from . import API_VERSION
from .config import WebError
from .query import exact_key,revision,VERDICTS
from .presentation import explain,entity_label
from .explorer import Explorer
from .case_browser import CaseBrowser,eligible,FRESH


CASE_COLUMNS="""c.*,w.revision AS window_revision,w.dirty_version,w.acked_version,
    a.source_window_revision AS analyzed_source_revision,a.model_version AS analyzed_model,
    a.summary_version AS analyzed_summary"""
CASE_JOINS="""JOIN userid.windows w ON w.source_scope=c.source_scope AND w.start_ns=c.window_ns
    LEFT JOIN userid.analysis_windows a ON a.source_scope=c.source_scope AND a.start_ns=c.window_ns"""


def freshness(row,config):
    if row["analyzed_source_revision"] is None:return "NO_ANALYSIS"
    if row["dirty_version"]!=row["acked_version"] or row["analyzed_source_revision"]!=row["window_revision"]:return "SOURCE_DIRTY"
    if row["analyzed_model"]!=config.model_version or row.get("model_version",config.model_version)!=config.model_version:return "MODEL_MISMATCH"
    if row["analyzed_summary"]!=config.summary_version:return "SUMMARY_MISMATCH"
    return "FRESH"


def summary(row,config):
    return dict(case_key=row["case_key"],window_start_ns=str(row["window_ns"]),window_end_ns=str(row["window_ns"]+FIVE),
        entity_type=row["entity_type"],entity_key=row["entity_key"],identity=row["identity"],services=row["services"],
        finding_count=row["total_count"],current_count=row["current_count"],state=row["review_state"],preview=row["preview"],
        freshness=freshness(row,config),analysis_revision=row["analysis_revision"],model_version=row["model_version"])


class Gateway:
    def __init__(self,config,connection,cursors):
        if not isinstance(connection,dict) or connection.get("dbname")!=config.database:raise ValueError("EXPECTED_DATABASE_CONFIG_MISMATCH")
        self.config=config;self.connection=dict(connection);self.cursors=cursors

    @contextmanager
    def session(self,*,write=False):
        db=Database(self.connection,expected_database=self.config.database,instance_id=self.config.instance_id,
            read_only=not write,connect_timeout=10,statement_ms=self.config.read_budget_ms,lock_ms=10000)
        try:
            if write:
                yield Reader(db,self.config,self.cursors)
            else:
                with db.conn.transaction():
                    db.conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    yield Reader(db,self.config,self.cursors)
        finally:db.close()


class Reader(Explorer,CaseBrowser):
    def __init__(self,database,config,cursors):
        self.database=database;self.conn=database.conn;self.config=config;self.cursors=cursors
        self.scope=config.source_scope;self.deadline=time.monotonic()+config.read_budget_ms/1000
        if not self.one("SELECT to_regclass('userid.case_index') AS name")["name"]:raise WebError("READ_MODEL_MIGRATION_REQUIRED",503)

    def execute(self,sql,args=()):
        began=time.monotonic()
        phase=getattr(self,'read_phase','metadata')
        remaining=int((self.deadline-time.monotonic())*1000)
        if remaining<1:
            exc=WebError("READ_TIMEOUT",503);exc.read_phase=phase;exc.read_elapsed_ms=0;raise exc
        # Transaction-local for reads; the write transaction also sets its own
        # budget. The source lock and write must not be retried with old input.
        local=self.conn.info.transaction_status.name!="IDLE"
        self.conn.execute("SELECT set_config('statement_timeout',%s,%s)",(str(remaining),local))
        try:return self.conn.execute(sql,args)
        except Exception as exc:
            exc.read_phase=phase;exc.read_elapsed_ms=round((time.monotonic()-began)*1000,1)
            raise

    def one(self,sql,args=()):return self.execute(sql,args).fetchone()
    def many(self,sql,args=()):return self.execute(sql,args).fetchall()

    def envelope(self,kind,data,next_cursor=None):
        return dict(api_version=API_VERSION,kind=kind,source_scope=self.scope,data=data,next_cursor=next_cursor)

    def epochs(self):
        row=self.one("""SELECT s.source_epoch,COALESCE(e.epoch,0) AS read_epoch FROM userid.sources s
            LEFT JOIN userid.read_epochs e USING(source_scope) WHERE s.source_scope=%s""",(self.scope,))
        if row is None:raise WebError("SOURCE_NOT_INITIALIZED",503)
        return [row["source_epoch"],str(row["read_epoch"])]

    def context(self,resource,extra):
        return dict(instance=self.config.instance_id,scope=self.scope,resource=resource,extra=extra,epochs=self.epochs())

    def ensure_ready(self,filters):
        missing=self.one("""SELECT 1 FROM userid.analysis_windows a LEFT JOIN userid.case_projection_windows p
            ON p.source_scope=a.source_scope AND p.window_ns=a.start_ns
            WHERE a.source_scope=%s AND a.start_ns>=%s AND a.start_ns<%s
            AND (p.analysis_revision IS NULL OR (p.analysis_revision<>a.revision OR p.projection_version<>2)) LIMIT 1""",
            (self.scope,int(filters.start_ns),int(filters.end_ns)))
        if missing:raise WebError("READ_MODEL_REBUILD_REQUIRED",503)

    def status(self):
        epochs=self.epochs()
        w=self.one("""SELECT w.start_ns,w.end_ns,w.revision AS window_revision,w.dirty_version,w.acked_version,w.published_at_ns,
            w.certificate->>'source_records' AS source_records,a.revision AS analysis_revision,a.source_window_revision AS analyzed_source_revision,
            a.model_version AS analyzed_model,a.summary_version AS analyzed_summary,a.analyzed_at_ns,
            a.summary->'health' AS health,a.summary->'reasons' AS reasons,a.summary->'counts' AS counts,a.summary->'coverage' AS coverage
            FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
            WHERE w.source_scope=%s ORDER BY w.start_ns DESC LIMIT 1""",(self.scope,))
        data=dict(source_epoch=epochs[0],read_epoch=epochs[1],expected_model_version=self.config.model_version,latest=None)
        if w:
            data["latest"]=dict(start_ns=str(w["start_ns"]),end_ns=str(w["end_ns"]),published_at_ns=str(w["published_at_ns"]),
                analyzed_at_ns=str(w["analyzed_at_ns"]) if w["analyzed_at_ns"] is not None else None,
                source_records=int(w["source_records"]),analysis_revision=w["analysis_revision"],freshness=freshness(w,self.config),
                health=w["health"] or {},reasons=w["reasons"] or {},counts=w["counts"] or {},coverage=w["coverage"])
        pending=self.one("""SELECT count(*) AS windows,min(start_ns) AS oldest_ns,min(dirty_since_ns) AS waiting_since_ns FROM
            (SELECT w.start_ns,w.dirty_since_ns FROM userid.windows w LEFT JOIN userid.analysis_windows a USING(source_scope,start_ns)
             WHERE w.source_scope=%s AND (w.dirty_version>w.acked_version OR a.model_version IS DISTINCT FROM %s)
             ORDER BY w.start_ns LIMIT 500001) q""",(self.scope,self.config.model_version))
        data["queue"]=dict(windows=pending["windows"],oldest_window_ns=str(pending["oldest_ns"]) if pending["oldest_ns"] is not None else None,wait_seconds=max(0.,(time.time_ns()-pending["waiting_since_ns"])/1e9) if pending["waiting_since_ns"] else None)
        from userid_product.storage.timing import timing_query,timing_summary
        data['telemetry']=timing_summary(self.many(*timing_query(self.scope,
            model_version=self.config.model_version,summary_version=self.config.summary_version)))
        return self.envelope("status",data)

    def cases(self,filters,cursor=None):
        self.ensure_ready(filters)
        ctx=self.context("cases",asdict(filters));params=[self.scope,int(filters.start_ns),int(filters.end_ns)];where=[]
        if filters.state=="OPEN":
            where += ["c.review_state IN ('ACTIVE','ACKNOWLEDGED')",eligible(),FRESH]
            params += [self.config.model_version,self.config.model_version,self.config.summary_version]
        elif filters.state!="ALL":where.append("c.review_state=%s");params.append(filters.state)
        if filters.actor_key:where.append("c.actor_key=%s");params.append(filters.actor_key)
        if filters.service:
            where.append(eligible(True));params.append(filters.service)
        if cursor:
            pos=self.cursors.decode(cursor,ctx)
            if not isinstance(pos,list) or len(pos)!=2:raise WebError("CURSOR_INVALID")
            from userid_product.identity import nanoseconds
            nanoseconds(pos[0]);exact_key(pos[1]);where.append("(c.window_ns,c.case_key)<(%s,%s)");params += [int(pos[0]),pos[1]]
        clause=" AND "+" AND ".join(where) if where else ""
        rows=self.many(f"""SELECT {CASE_COLUMNS} FROM userid.case_index c {CASE_JOINS}
            WHERE c.source_scope=%s AND c.window_ns>=%s AND c.window_ns<%s {clause}
            ORDER BY c.window_ns DESC,c.case_key DESC LIMIT %s""",params+[self.config.page_size+1])
        visible=self.primary_rows(rows[:self.config.page_size],filters.service)
        nxt=self.cursors.encode(ctx,[str(visible[-1]["window_ns"]),visible[-1]["case_key"]]) if len(rows)>len(visible) else None
        return self.envelope("case_list",dict(items=[summary(r,self.config) for r in visible],filters=asdict(filters)),nxt)

    def case_row(self,key):
        exact_key(key)
        row=self.one(f"SELECT {CASE_COLUMNS} FROM userid.case_index c {CASE_JOINS} WHERE c.source_scope=%s AND c.case_key=%s",(self.scope,key))
        if row is None:raise WebError("CASE_NOT_FOUND",404)
        marker=self.one("SELECT analysis_revision,projection_version FROM userid.case_projection_windows WHERE source_scope=%s AND window_ns=%s",(self.scope,row["window_ns"]))
        actual=self.one("SELECT revision FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s",(self.scope,row["window_ns"]))
        if marker is None or marker["analysis_revision"]!=actual["revision"] or marker["projection_version"]!=2:raise WebError("READ_MODEL_REBUILD_REQUIRED",503)
        return self.primary_rows([row])[0]

    def finding_rows(self,key,limit,position=None):
        params=[self.scope,key];clause=""
        active="(f.is_current AND f.body->>'status'='ANOMALY' AND v.verdict IS DISTINCT FROM 'DISMISSED')"
        if position is not None:
            if not isinstance(position,list) or len(position)!=2 or type(position[0]) is not bool:raise WebError("CURSOR_INVALID")
            exact_key(position[1]);clause=f" AND ({active},f.finding_key)<(%s,%s)";params += position
        return self.many(f"""SELECT f.body,f.is_current,{active} AS active FROM userid.case_findings m
            JOIN userid.findings f USING(source_scope,finding_key)
            LEFT JOIN LATERAL(SELECT verdict FROM userid.feedback v WHERE v.source_scope=f.source_scope
                AND v.finding_key=f.finding_key AND v.finding_revision=f.revision ORDER BY feedback_id DESC LIMIT 1) v ON true
            WHERE m.source_scope=%s AND m.case_key=%s {clause}
            ORDER BY {active} DESC,f.finding_key DESC LIMIT %s""",params+[limit])

    def case(self,key,cursor=None):
        row=self.case_row(key);ctx=self.context("case_findings",[key,row["analysis_revision"]])
        position=self.cursors.decode(cursor,ctx) if cursor else None
        core=self.finding_rows(key,32)
        if not core:raise WebError("CASE_PROJECTION_INVALID",503)
        page=self.finding_rows(key,self.config.finding_page_size+1,position)
        visible=page[:self.config.finding_page_size]
        feedback=[];notes={}
        unique={f["body"]["finding_key"]:f for f in core+visible}
        for f in unique.values():
            body=f["body"]
            note=self.one("""SELECT finding_key,finding_revision,verdict,note,recorded_at_ns FROM userid.feedback
                WHERE source_scope=%s AND finding_key=%s AND finding_revision=%s ORDER BY feedback_id DESC LIMIT 1""",
                (self.scope,body["finding_key"],body["finding_revision"]))
            if note:notes[body["finding_key"]]=dict(note,recorded_at_ns=str(note["recorded_at_ns"]))
        feedback=[notes[f["body"]["finding_key"]] for f in core if f["body"]["finding_key"] in notes]
        thin=summary(row,self.config)
        case=dict(record_type="CaseView",contract_version=core[0]["body"]["contract_version"],source_scope=self.scope,case_key=key,
            revision=row["analysis_revision"],state=row["review_state"],actor_key=row["actor_key"],
            title=entity_label(thin)[:256],explanation=explain(row["preview"]),findings=[f["body"] for f in core],feedback=feedback)
        validate_record(case)
        nxt=self.cursors.encode(ctx,[visible[-1]["active"],visible[-1]["body"]["finding_key"]]) if len(page)>len(visible) else None
        return self.envelope("case_detail",dict(case=case,summary=thin,core_truncated=row["total_count"]>len(core),
            findings=[dict(finding=f["body"],is_current=f["is_current"],latest_feedback=notes.get(f["body"]["finding_key"])) for f in visible]),nxt)

    def behavior(self,key,pin=None):
        exact_key(key)
        if pin is not None:pin=revision(str(pin))
        current=self.one("SELECT revision FROM userid.requests WHERE source_scope=%s AND behavior_key=%s",(self.scope,key))
        if current is None:raise WebError("BEHAVIOR_NOT_FOUND",404)
        selected=pin or current["revision"]
        row=self.one("SELECT body FROM userid.behavior_history WHERE source_scope=%s AND behavior_key=%s AND revision=%s",(self.scope,key,selected))
        if row is None:raise WebError("BEHAVIOR_REVISION_NOT_FOUND",404)
        validate_record(row["body"])
        return self.envelope("behavior",dict(behavior=row["body"],current_revision=current["revision"],matches_current=current["revision"]==selected))

    def witnesses(self,key,finding_key,pin,cursor=None):
        self.case_row(key);exact_key(finding_key);pin=revision(str(pin))
        f=self.one("""SELECT h.body FROM userid.case_findings m JOIN userid.finding_history h USING(source_scope,finding_key)
            WHERE m.source_scope=%s AND m.case_key=%s AND m.finding_key=%s AND h.revision=%s""",(self.scope,key,finding_key,pin))
        if f is None:raise WebError("FINDING_REVISION_NOT_FOUND",404)
        body=f["body"];self.witness_finding=body
        ctx=dict(resource="pinned_witnesses",scope=self.scope,instance=self.config.instance_id,
            case_key=key,finding_key=finding_key,revision=pin,fingerprint=digest(body["witnesses"]))
        offset=self.cursors.decode(cursor,ctx) if cursor else 0
        if type(offset) is not int or not 0<=offset<=64:raise WebError("CURSOR_INVALID")
        selected=body["witnesses"][offset:offset+self.config.witness_page_size]
        from .witnesses import applicability,subjects
        out=[]
        for w in selected:
            current=self.one("SELECT revision FROM userid.requests WHERE source_scope=%s AND behavior_key=%s",(self.scope,w["behavior_key"]))
            pinned=self.one("SELECT body FROM userid.behavior_history WHERE source_scope=%s AND behavior_key=%s AND revision=%s",(self.scope,w["behavior_key"],w["behavior_revision"]))
            behavior=pinned["body"] if pinned else None
            applicable,reason=applicability(body,behavior)
            out.append(dict(behavior_key=w["behavior_key"],pinned_revision=w["behavior_revision"],current_revision=current["revision"] if current else None,
                availability="AVAILABLE" if behavior else "MISSING",applicability=applicable,reason=reason,pinned=behavior,
                subjects=[dict(value_type="integer" if type(v) is int else "string",text=str(v))
                          for v in subjects(body,behavior)] if behavior and applicable=="MATCHES_SIGNAL" else []))
        end=offset+len(selected);nxt=self.cursors.encode(ctx,end) if end<len(body["witnesses"]) else None
        return self.envelope("witnesses",dict(case_key=key,finding_key=finding_key,finding_revision=pin,items=out,total_witnesses=len(body["witnesses"])),nxt)

    def feedback_log(self,key,cursor=None):
        row=self.case_row(key);ctx=self.context("feedback",[key,row["analysis_revision"]]);params=[self.scope,key];clause=""
        if cursor:
            from userid_product.identity import nanoseconds
            pos=self.cursors.decode(cursor,ctx);nanoseconds(pos);clause=" AND v.feedback_id<%s";params.append(int(pos))
        records=self.many(f"""SELECT v.*,f.revision AS current_revision,f.is_current FROM userid.case_findings m
            JOIN userid.feedback v USING(source_scope,finding_key) JOIN userid.findings f USING(source_scope,finding_key)
            WHERE m.source_scope=%s AND m.case_key=%s {clause} ORDER BY v.feedback_id DESC LIMIT %s""",params+[self.config.feedback_page_size+1])
        visible=records[:self.config.feedback_page_size]
        out=[dict(feedback_id=str(r["feedback_id"]),feedback={k:(str(r[k]) if k=="recorded_at_ns" else r[k]) for k in
             ("finding_key","finding_revision","verdict","note","recorded_at_ns")},reviewer=r["reviewer"],
             current_finding_revision=r["current_revision"],applies_to_current=r["is_current"] and r["current_revision"]==r["finding_revision"]) for r in visible]
        nxt=self.cursors.encode(ctx,str(visible[-1]["feedback_id"])) if len(records)>len(visible) else None
        return self.envelope("feedback_log",dict(items=out),nxt)

    def review(self,key,payload):
        expected={"finding_key","finding_revision","case_revision","verdict","note","submission_id"}
        if not isinstance(payload,dict) or set(payload)!=expected:raise WebError("REVIEW_FIELDS_INVALID")
        exact_key(key);exact_key(payload["finding_key"])
        for name in ("finding_revision","case_revision"):
            if type(payload[name]) is not int or not 1<=payload[name]<=2147483647:raise WebError("REVISION_INVALID")
        if payload["verdict"] not in VERDICTS or not isinstance(payload["note"],str) or len(payload["note"])>4000 or "\x00" in payload["note"]:raise WebError("FEEDBACK_INVALID")
        sid=payload["submission_id"]
        if not isinstance(sid,str) or not re.fullmatch(r"[a-f0-9]{32}",sid):raise WebError("SUBMISSION_ID_INVALID")
        signature=digest([key,self.config.reviewer,payload]);repository=Repository(self.database)
        with repository.transaction():
            repository._lock(self.scope)
            prior=self.one("SELECT content_hash,feedback_id FROM userid.review_submissions WHERE source_scope=%s AND submission_id=%s",(self.scope,sid))
            if prior:
                if prior["content_hash"]!=signature:raise WebError("SUBMISSION_CONFLICT",409)
                return self.envelope("feedback",dict(feedback_id=str(prior["feedback_id"]),case_key=key,replayed=True))
            row=self.case_row(key)
            if row["analysis_revision"]!=payload["case_revision"] or freshness(row,self.config)!="FRESH":raise WebError("REVIEW_STALE",409)
            f=self.one("""SELECT f.revision,f.is_current,f.body FROM userid.case_findings m JOIN userid.findings f USING(source_scope,finding_key)
                WHERE m.source_scope=%s AND m.case_key=%s AND m.finding_key=%s FOR UPDATE OF f""",(self.scope,key,payload["finding_key"]))
            if f is None:raise WebError("FINDING_NOT_IN_CASE",404)
            if not f["is_current"] or f["revision"]!=payload["finding_revision"] or f["body"]["status"]!="ANOMALY":raise WebError("REVIEW_STALE",409)
            fid=repository._record_feedback(self.scope,payload["finding_key"],payload["finding_revision"],payload["verdict"],payload["note"],self.config.reviewer)
            self.execute("INSERT INTO userid.review_submissions VALUES(%s,%s,%s,%s)",(self.scope,sid,signature,int(fid)))
        return self.envelope("feedback",dict(feedback_id=fid,case_key=key,replayed=False))
