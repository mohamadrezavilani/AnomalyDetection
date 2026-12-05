"""Read-only behavior explorer. HTML projections never replace pinned witnesses.

The first query pages indexed keys before reading JSON. Filters bind values and
the authenticated cursor pins the displayed range, source and read epochs.
"""
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
import json
import re
from zoneinfo import ZoneInfo

from compact_behavior.context import normalized_ip
from compact_behavior.extract import identity
from contracts.userid.validate import key, positive_int64
from userid_product.identity import nanoseconds
from .config import WebError
from .calendar import iso_day,iso_local
from .query import exact_key, filters as case_filters

ZONE = ZoneInfo("Asia/Tehran")
FIELDS = ("request_id", "user_id", "ip", "from", "to", "scope", "cursor")
IP_INDEX = "userid_web_ip_values"
IP_EXPRESSION = "jsonb_path_query_array(body::jsonb, '$.observations.request_context.values.ip[*].value'::jsonpath)"
# Keep these exact expressions shared by queries and optional partial indexes.
ATTEMPT = "(body->'observations'->'attempt'->>'kind') = ANY (ARRAY['ACCESS_DENIED','RATE_LIMIT','INVALID_SESSION'])"
DESTINATION = """CASE WHEN ("""+ATTEMPT+""") THEN NULLIF(body->'observations'->'attempt'->>'requested_service','')
 ELSE COALESCE(NULLIF(body->>'service_key',''),NULLIF(body->>'api','')) END"""
UNKNOWN = '('+DESTINATION+') IS NULL'


def ip_index_ready(reader):
    row=reader.one("""SELECT i.indisvalid,am.amname,pg_get_expr(i.indexprs,i.indrelid) AS expression
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
        WHERE i.indexrelid=to_regclass('userid.userid_web_ip_values') AND i.indrelid='userid.behaviors'::regclass""")
    # PostgreSQL prints JSONPath member names in double quotes, even when the
    # input expression used the equivalent unquoted spelling.
    compact=lambda s:re.sub(r'["\s()]', "", s or "")
    return bool(row and row["indisvalid"] and row["amname"]=="gin" and compact(row["expression"])==compact(IP_EXPRESSION))


@dataclass(frozen=True)
class BehaviorFilters:
    request_id: str
    user_id: str
    actor_key: str
    ip: str
    start: str
    end: str
    start_ns: str
    end_ns: str
    scope: str


def behavior_filters(args, source_scope, latest_ns):
    rid = args.get("request_id", "").strip()
    if rid:
        rid = identity(rid)
        if rid is None or not re.fullmatch(r"[a-f0-9]{32}",rid): raise WebError("REQUESTID_INVALID")
    uid = args.get("user_id", "")
    if uid and not positive_int64(uid): raise WebError("USERID_INVALID")
    ip = args.get("ip", "").strip()
    if ip:
        ip = normalized_ip(ip)
        if ip is None: raise WebError("IP_INVALID")
    selection = args.get("scope", "all" if rid else "meaningful")
    if selection not in ("meaningful", "all", "attempts", "unknown"):
        raise WebError("BEHAVIOR_SCOPE_INVALID")
    start, end = args.get("from", "").strip(), args.get("to", "").strip()
    # Exact RequestID uses the primary key and may find an older request. Other
    # searches always show a bounded interval, based on the received data.
    if not start and not end and rid:
        low = high = ""
    else:
        latest = datetime.fromtimestamp(int(latest_ns) // 1_000_000_000, ZONE)
        default_end = latest.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        def instant(value):
            value=iso_local(value)
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(?::[0-9]{2})?", value):
                raise ValueError()
            return datetime.fromisoformat(value).replace(tzinfo=ZONE)
        try:
            hi = instant(end) if end else (instant(start) + timedelta(days=1) if start else default_end)
            lo = instant(start) if start else hi - timedelta(days=1)
            if not timedelta(0) < hi-lo <= timedelta(days=30): raise ValueError()
            low, high = str(int(lo.timestamp())*1_000_000_000), str(int(hi.timestamp())*1_000_000_000)
            nanoseconds(low); nanoseconds(high)
            start, end = lo.strftime("%Y-%m-%dT%H:%M:%S"), hi.strftime("%Y-%m-%dT%H:%M:%S")
        except (ValueError, TypeError, OverflowError):
            raise WebError("DATE_RANGE_INVALID") from None
    return BehaviorFilters(rid, uid, key("userid-actor-1", source_scope, uid) if uid else "", ip,
                           start, end, low, high, selection)


def operation(body):
    attempt = body.get("observations", {}).get("attempt") or {}
    meaningful=body.get("operation_role") in ("business","user_management")
    role="attempts" if attempt else "meaningful" if meaningful else body.get("operation_role","unknown")
    label=("تلاش ردشده" if attempt else "درخواست ناتمام" if body.get("state")!="COMPLETE" else
           "عملیات خدمت" if meaningful else "عملیات پشتیبانی" if role in ("support","system") else "خدمت نامعلوم")
    registered=body.get('api')
    destination=attempt.get('requested_service') if attempt else (body.get('service_key') or registered)
    executed=(body.get('service_key') if not attempt and body.get('state')=='COMPLETE'
              and body.get('features',{}).get('service_eligible') else None)
    if not attempt and not meaningful and destination:label='نقش عملیات نامعلوم' if role=='unknown' else label
    return dict(service=destination,registered_api=registered,requested_service=attempt.get('requested_service'),executed_service=executed,
                role=role,label=label,
                attempt_kind=attempt.get("kind"))


def behavior_view(body):
    """The same semantic row is used in the list and the detail view."""
    context = body.get("observations", {}).get("request_context", {})
    return dict(**operation(body), identity=body["identity"],
                ips=[i["value"] for i in context.get("values", {}).get("ip", [])],
                agents=[i["value"] for i in context.get("values", {}).get("user_agent", [])],
                context_limited=context.get("limited", []))


class Explorer:
    def range_coverage(self,start,end):
        if not start:return None
        five=300_000_000_000;low=int(start)//five*five;high=(int(end)+five-1)//five*five
        self.read_phase='coverage'
        row=self.one("""SELECT count(*) AS windows,count(*) FILTER(WHERE certificate->>'complete'='true') AS complete_windows,
            COALESCE(sum((certificate->>'source_records')::bigint),0) AS raw_documents
            FROM userid.windows WHERE source_scope=%s AND start_ns>=%s AND start_ns<%s""",(self.scope,low,high))
        row['expected_windows']=(high-low)//five
        row['raw_documents']=int(row['raw_documents'])
        row['status']='NO_COVERAGE' if not row['windows'] else 'COMPLETE' if row['complete_windows']==row['expected_windows'] else 'PARTIAL'
        row['source_finality']='NOT_ESTABLISHED'
        return row

    def latest_data_ns(self):
        row = self.one("SELECT start_ns FROM userid.windows WHERE source_scope=%s ORDER BY start_ns DESC LIMIT 1", (self.scope,))
        if row: return row["start_ns"]
        row = self.one("SELECT start_ns FROM userid.sources WHERE source_scope=%s", (self.scope,))
        if row is None: raise WebError("SOURCE_NOT_INITIALIZED", 503)
        return row["start_ns"]

    def html_case_filters(self, args):
        values = dict(args)
        if not values.get("date"):
            values["date"] = datetime.fromtimestamp(self.latest_data_ns() // 1_000_000_000, ZONE).strftime("%Y-%m-%d")
        try:values['date']=iso_day(values['date'])
        except ValueError:raise WebError('DATE_RANGE_INVALID') from None
        return case_filters(values, self.scope)

    def behaviors(self, args, *, require_user=False):
        q = behavior_filters(args, self.scope, self.latest_data_ns())
        if require_user and not q.user_id:
            return dict(items=[], filters=asdict(q), next_cursor=None, user_required=True)
        ctx = self.context("behaviors", asdict(q))
        pos = self.cursors.decode(args["cursor"], ctx) if args.get("cursor") else None
        where, params = ["r.source_scope=%s"], [self.scope]
        if q.start_ns:
            # Logical buckets are the indexed causal home of each request. The
            # exact timestamp predicate also applies inside boundary buckets.
            low = int(q.start_ns)//300_000_000_000*300_000_000_000
            where += ["r.logical_window_ns>=%s", "r.logical_window_ns<%s",
                      "COALESCE(b.occurred_at_ns,r.logical_window_ns)>=%s",
                      "COALESCE(b.occurred_at_ns,r.logical_window_ns)<%s"]
            params += [low, int(q.end_ns), int(q.start_ns), int(q.end_ns)]
        for value, clause in ((q.request_id, "r.request_id=%s"), (q.actor_key, "b.actor_key=%s")):
            if value: where.append(clause); params.append(value)
        if q.ip:
            if not ip_index_ready(self): raise WebError("IP_SEARCH_INDEX_REQUIRED", 503)
            where.append(IP_EXPRESSION+" @> %s::jsonb"); params.append(json.dumps([q.ip]))
        attempt = ATTEMPT.replace('body','b.body')
        # Meaningful includes bound refusals, as in the old Viewer; their role
        # is displayed explicitly and never counted as a successful execution.
        if q.scope == "attempts": where.append("("+attempt+")")
        elif q.scope == "meaningful":
            where += ["(b.body->>'operation_role' IN ('business','user_management') OR b.body->'observations'->'attempt'->>'requested_service' IS NOT NULL)"]
        elif q.scope == "unknown":
            where += [UNKNOWN.replace('body','b.body')]
        if q.scope in ('attempts','unknown') and q.start_ns:
            # Redundant timestamp range exposes the small partial index while
            # retaining logical-window fallback for incomplete requests.
            where.append('(b.occurred_at_ns IS NULL OR (b.occurred_at_ns>=%s AND b.occurred_at_ns<%s))')
            params += [int(q.start_ns),int(q.end_ns)]
        if pos is not None:
            if not isinstance(pos, list) or len(pos) != 3: raise WebError("CURSOR_INVALID")
            nanoseconds(pos[0]); nanoseconds(pos[1]); exact_key(pos[2])
            where.append("(r.logical_window_ns,COALESCE(b.occurred_at_ns,r.logical_window_ns),r.behavior_key)<(%s,%s,%s)")
            params += [int(pos[0]), int(pos[1]), pos[2]]
        self.read_phase='key_search'
        rows = self.many("""SELECT r.behavior_key,r.logical_window_ns,
            COALESCE(b.occurred_at_ns,r.logical_window_ns) AS sort_ns
            FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
            WHERE """+" AND ".join(where)+""" ORDER BY r.logical_window_ns DESC,
            COALESCE(b.occurred_at_ns,r.logical_window_ns) DESC,r.behavior_key DESC LIMIT %s""",
            params+[self.config.page_size+1])
        visible = rows[:self.config.page_size]
        self.read_phase='detail_fetch'
        bodies = self.many("""SELECT behavior_key,json_build_object('user_id',body->'identity'->'user_id',
            'status',body->'identity'->'status','kind',body->'identity'->'kind') AS identity,body->'result' AS result,
            json_build_object('request_context',body->'observations'->'request_context',
            'attempt',body->'observations'->'attempt') AS observations,body->>'request_id' AS request_id,
            body->>'api' AS api,body->>'service_key' AS service_key,body->>'operation_role' AS operation_role,
            body->>'occurred_at_ns' AS occurred_at_ns,body->>'state' AS state,body->'quality' AS quality,
            json_build_object('service_eligible',body->'features'->'service_eligible') AS features,
            body->'features'->'input'->>'status' AS input_status,body->'features'->'output'->>'status' AS output_status
            FROM userid.behaviors WHERE source_scope=%s AND behavior_key=ANY(%s)""",
            (self.scope, [r["behavior_key"] for r in visible])) if visible else []
        mapped = {r["behavior_key"]: dict(r, view=behavior_view(r)) for r in bodies}
        nxt = self.cursors.encode(ctx, [str(visible[-1]["logical_window_ns"]), str(visible[-1]["sort_ns"]), visible[-1]["behavior_key"]]) if len(rows)>len(visible) else None
        coverage=self.range_coverage(q.start_ns,q.end_ns)
        return dict(items=[mapped[r["behavior_key"]] for r in visible], filters=asdict(q), next_cursor=nxt, user_required=False,coverage=coverage)

    def signals(self, args):
        """Page current persisted findings. NORMAL decisions are health counts,
        not fabricated per-user rows. Every row links to its case and witnesses.
        """
        q = self.html_case_filters(dict(args, state="ALL"))
        self.ensure_ready(q)
        ctx = self.context("signals", asdict(q))
        where = ["f.source_scope=%s", "f.window_ns>=%s", "f.window_ns<%s", "f.is_current", "f.body->>'status'='ANOMALY'"]
        params = [self.scope, int(q.start_ns), int(q.end_ns)]
        if q.actor_key: where.append("c.actor_key=%s"); params.append(q.actor_key)
        if q.service:
            where.append("EXISTS(SELECT 1 FROM userid.case_services s WHERE s.source_scope=c.source_scope AND s.case_key=c.case_key AND s.service_key=%s)")
            params.append(q.service)
        if args.get("cursor"):
            pos = self.cursors.decode(args["cursor"], ctx)
            if not isinstance(pos, list) or len(pos)!=2: raise WebError("CURSOR_INVALID")
            nanoseconds(pos[0]); exact_key(pos[1])
            where.append("(f.window_ns,f.finding_key)<(%s,%s)"); params += [int(pos[0]), pos[1]]
        rows = self.many("""SELECT f.finding_key,f.window_ns,json_build_object('method',f.body->'method',
            'dimension',f.body->'dimension','observed',f.body->'observed','threshold',f.body->'threshold',
            'status',f.body->'status','details',json_build_object('unit',f.body->'details'->'unit')) AS body,
            c.case_key,c.identity,c.entity_type,c.entity_key,c.review_state,
            w.revision AS window_revision,w.dirty_version,w.acked_version,
            a.source_window_revision AS analyzed_source_revision,a.model_version AS analyzed_model,a.summary_version AS analyzed_summary
            FROM userid.findings f JOIN userid.case_findings cf USING(source_scope,finding_key)
            JOIN userid.case_index c ON c.source_scope=cf.source_scope AND c.case_key=cf.case_key
            JOIN userid.windows w ON w.source_scope=f.source_scope AND w.start_ns=f.window_ns
            LEFT JOIN userid.analysis_windows a ON a.source_scope=w.source_scope AND a.start_ns=w.start_ns
            WHERE """+" AND ".join(where)+" ORDER BY f.window_ns DESC,f.finding_key DESC LIMIT %s", params+[self.config.page_size+1])
        visible = rows[:self.config.page_size]
        from .repository import freshness
        for row in visible: row["freshness"] = freshness(row, self.config)
        nxt = self.cursors.encode(ctx, [str(visible[-1]["window_ns"]), visible[-1]["finding_key"]]) if len(rows)>len(visible) else None
        return dict(items=visible, filters=asdict(q), next_cursor=nxt)
