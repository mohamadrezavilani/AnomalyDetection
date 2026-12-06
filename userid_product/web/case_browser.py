"""Current operator reasons, including installations with older projection writers.

Feedback is pinned to the current finding revision. Selection happens before
pagination. HTML groups have their own signed cursor; the JSON case API keeps
its case cursor and explicit historical states.
"""
from dataclasses import asdict
from .config import WebError
from .query import exact_key
from userid_product.identity import nanoseconds
from userid_product import read_model
from psycopg.types.json import Json
from compact_behavior.extract import digest

SERVICE = """COALESCE(NULLIF(f.body->>'service_key',''),CASE
 WHEN f.body->>'method' IN ('target_diversity','repeated_target','long_target_enumeration')
 THEN regexp_replace(f.body->>'dimension','::[^:]*$','')
 WHEN f.body->>'method' IN ('peer_actor_rate','access_denied_attempts','rate_limit_rejections')
 THEN NULLIF(f.body->>'dimension','') END)"""
MEMBERS = """FROM userid.case_findings m JOIN userid.findings f USING(source_scope,finding_key)
 LEFT JOIN LATERAL(SELECT verdict FROM userid.feedback v WHERE v.source_scope=f.source_scope
 AND v.finding_key=f.finding_key AND v.finding_revision=f.revision ORDER BY feedback_id DESC LIMIT 1) v ON true
 WHERE m.source_scope=c.source_scope AND m.case_key=c.case_key AND f.is_current
 AND f.body->>'status'='ANOMALY' AND v.verdict IS DISTINCT FROM 'DISMISSED'"""
# Finding bodies are JSON text. Extract these scalar fields in one function
# scan instead of repeatedly parsing the entire evidence body per expression.
METADATA_MEMBERS = MEMBERS.replace(' LEFT JOIN LATERAL',
    ' JOIN LATERAL json_to_record(f.body) AS fm(service_key text,method text,dimension text,status text) ON true\n LEFT JOIN LATERAL',1).replace("f.body->>'status'",'fm.status')
METADATA_SERVICE = SERVICE
for _field in ('service_key','method','dimension'):
    METADATA_SERVICE=METADATA_SERVICE.replace("f.body->>'"+_field+"'",'fm.'+_field)
FRESH = """w.dirty_version=w.acked_version AND a.source_window_revision=w.revision
 AND a.model_version=%s AND c.model_version=%s AND a.summary_version=%s"""
PREVIEW = ('method','observed','threshold','reason_code','service_key','dimension','details')


def eligible(service=False):
    return 'EXISTS(SELECT 1 '+MEMBERS+(' AND '+SERVICE+'=%s' if service else '')+')'


class CaseBrowser:
    def primary_rows(self, rows, service=''):
        """One bounded PK-backed query, also correcting pre-upgrade projections."""
        if not rows:return rows
        params=[self.scope,[r['case_key'] for r in rows]]
        clause=' AND '+SERVICE+'=%s' if service else ''
        if service:params.append(service)
        selected=self.many("""SELECT c.case_key,p.body,p.verdict FROM userid.case_index c
            LEFT JOIN LATERAL(SELECT f.body,v.verdict """+MEMBERS+clause+"""
            ORDER BY (v.verdict='CONFIRMED') DESC NULLS LAST,f.finding_key LIMIT 1) p ON true
            WHERE c.source_scope=%s AND c.case_key=ANY(%s)""",
            ([service] if service else [])+params[:2])
        mapped={r['case_key']:r for r in selected}
        for row in rows:
            p=mapped[row['case_key']];body=p['body']
            row['primary']=body;row['primary_verdict']=p['verdict']
            row['preview']={k:body[k] for k in PREVIEW} if body else None
            # These are the services substantiated by the displayed reason.
            row['services']=read_model.services(body) if body else []
            row['network_ips']=[]
        self.network_context(rows)
        return rows

    def network_context(self,rows):
        pins=[dict(case_key=r['case_key'],behavior_key=r['primary']['witnesses'][0]['behavior_key'],
                   revision=r['primary']['witnesses'][0]['behavior_revision']) for r in rows
              if r['entity_type']=='NETWORK' and r['primary'] and r['primary']['witnesses']]
        if pins:
            contexts=self.many("""SELECT p.case_key,h.body->'observations'->'request_context'->'values'->'ip' AS ips
                FROM jsonb_to_recordset(%s::jsonb) p(case_key text,behavior_key text,revision integer)
                JOIN userid.behavior_history h ON h.source_scope=%s AND h.behavior_key=p.behavior_key AND h.revision=p.revision""",(Json(pins),self.scope))
            bykey={r['case_key']:r for r in rows}
            for record in contexts:
                row=bykey[record['case_key']]
                row['network_ips']=[ip['value'] for ip in record['ips'] or []
                    if digest([self.scope,'request-ip-1',ip['value']])==row['entity_key']]
    def case_browser(self, filters, view='services', cursor=None):
        from .repository import CASE_COLUMNS,CASE_JOINS,summary
        if view not in ('services','users','all'):raise WebError('CASE_VIEW_INVALID')
        self.ensure_ready(filters)
        ctx=self.context('case_groups',[view,asdict(filters)])
        params=[self.scope,int(filters.start_ns),int(filters.end_ns),
                self.config.model_version,self.config.model_version,self.config.summary_version]
        where=[FRESH]
        if filters.state=='OPEN':where.append("c.review_state IN ('ACTIVE','ACKNOWLEDGED')")
        elif filters.state!='ALL':where.append('c.review_state=%s');params.append(filters.state)
        if filters.actor_key:where.append('c.actor_key=%s');params.append(filters.actor_key)
        if view=='users':where.append("c.entity_type='ACTOR' AND c.actor_key IS NOT NULL AND c.identity->>'user_id' IS NOT NULL")
        # Freeze the cheap window/model/state candidates before touching JSON.
        candidates="""WITH candidates AS MATERIALIZED(SELECT c.source_scope,c.case_key,c.window_ns,c.actor_key
            FROM userid.case_index c """+CASE_JOINS+" WHERE c.source_scope=%s AND c.window_ns>=%s AND c.window_ns<%s AND "+' AND '.join(where)+') '
        if view=='services':
            service_clause=' AND '+METADATA_SERVICE+'=%s' if filters.service else ''
            if filters.service:params.append(filters.service)
            # This lateral already proves eligibility; do not repeat EXISTS
            # over the same findings and revision-pinned feedback for each case.
            membership='SELECT c.case_key,c.window_ns,s.service AS group_key FROM candidates c JOIN LATERAL(SELECT DISTINCT '+METADATA_SERVICE+' AS service '+METADATA_MEMBERS+service_clause+') s ON s.service IS NOT NULL'
        else:
            group='c.actor_key' if view=='users' else 'c.case_key'
            membership='SELECT c.case_key,c.window_ns,'+group+' AS group_key FROM candidates c WHERE '+eligible(bool(filters.service))
            if filters.service:params.append(filters.service)
        position=''
        if cursor:
            pos=self.cursors.decode(cursor,ctx)
            if not isinstance(pos,list) or len(pos)!=2:raise WebError('CURSOR_INVALID')
            nanoseconds(pos[0])
            if not isinstance(pos[1],str) or not 1<=len(pos[1])<=160:raise WebError('CURSOR_INVALID')
            position=' WHERE (latest_ns,group_key)<(%s,%s)';params += [int(pos[0]),pos[1]]
        params += [self.config.page_size+1,1 if view=='all' else 3,self.scope]
        primary_clause=' AND '+SERVICE+'=s.group_key' if view=='services' else ' AND '+SERVICE+'=%s' if filters.service else ''
        if view!='services' and filters.service:params.append(filters.service)
        self.read_phase='case_group_page'
        rows=self.many(candidates+""", eligible AS MATERIALIZED("""+membership+"""),
            groups AS(SELECT group_key,max(window_ns) AS latest_ns,count(*) AS cases FROM eligible GROUP BY group_key),
            selected AS MATERIALIZED(SELECT * FROM groups"""+position+""" ORDER BY latest_ns DESC,group_key DESC LIMIT %s),
            members AS(SELECT s.group_key,e.case_key FROM selected s JOIN LATERAL(
                SELECT e.case_key FROM eligible e WHERE e.group_key=s.group_key
                ORDER BY e.window_ns DESC,e.case_key DESC LIMIT %s) e ON true)
            SELECT s.group_key,s.latest_ns AS group_latest_ns,s.cases AS group_cases,"""+CASE_COLUMNS+""",
                p.body AS primary_body,p.verdict AS primary_verdict
            FROM selected s JOIN members m ON m.group_key=s.group_key
            JOIN userid.case_index c ON c.source_scope=%s AND c.case_key=m.case_key """+CASE_JOINS+"""
            JOIN LATERAL(SELECT f.body,v.verdict """+MEMBERS+primary_clause+"""
                ORDER BY (v.verdict='CONFIRMED') DESC NULLS LAST,f.finding_key LIMIT 1) p ON true
            ORDER BY s.latest_ns DESC,s.group_key DESC,c.window_ns DESC,c.case_key DESC""",params)
        # The same eligible CTE supplies group counts, membership and page rows
        # in one snapshot/query. Only the selected reasons load full JSON.
        for row in rows:
            row['primary']=row.pop('primary_body');row['network_ips']=[]
            row['preview']={k:row['primary'][k] for k in PREVIEW}
            row['services']=[row['group_key']] if view=='services' else read_model.services(row['primary'])
        self.network_context(rows)
        groups={}
        for row in rows:
            key=row['group_key']
            if key not in groups:groups[key]=dict(group_key=key,latest_ns=row['group_latest_ns'],cases=row['group_cases'],items=[],
                                                user_id=row['identity']['user_id'] if view=='users' else None)
            item=summary(row,self.config)
            item.update(primary=row['primary'],primary_verdict=row['primary_verdict'],network_ips=row['network_ips'])
            groups[key]['items'].append(item)
        ordered=list(groups.values());visible=ordered[:self.config.page_size]
        nxt=self.cursors.encode(ctx,[str(visible[-1]['latest_ns']),visible[-1]['group_key']]) if len(ordered)>len(visible) else None
        return dict(groups=visible,filters=asdict(filters),view=view,next_cursor=nxt)
