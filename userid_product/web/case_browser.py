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
        return rows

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
        if filters.service:where.append(eligible(True));params.append(filters.service)
        else:where.append(eligible())
        join=''
        if view=='services':
            join=' JOIN LATERAL(SELECT DISTINCT '+SERVICE+' AS service '+MEMBERS+') s ON s.service IS NOT NULL'
            group='s.service'
            if filters.service:where.append('s.service=%s');params.append(filters.service)
        elif view=='users':
            group='c.actor_key';where.append("c.entity_type='ACTOR' AND c.actor_key IS NOT NULL AND c.identity->>'user_id' IS NOT NULL")
        else:group='c.case_key'
        cte="""WITH eligible AS MATERIALIZED(SELECT c.case_key,c.window_ns,"""+group+" AS group_key FROM userid.case_index c "+CASE_JOINS+join+" WHERE c.source_scope=%s AND c.window_ns>=%s AND c.window_ns<%s AND "+' AND '.join(where)+') '
        position='';pos=[]
        if cursor:
            p=self.cursors.decode(cursor,ctx)
            if not isinstance(p,list) or len(p)!=2:raise WebError('CURSOR_INVALID')
            nanoseconds(p[0])
            if not isinstance(p[1],str) or not 1<=len(p[1])<=160:raise WebError('CURSOR_INVALID')
            position=' WHERE (latest_ns,group_key)<(%s,%s)';pos=[int(p[0]),p[1]]
        groups=self.many(cte+""", groups AS(SELECT group_key,max(window_ns) AS latest_ns,count(*) AS cases
            FROM eligible GROUP BY group_key) SELECT * FROM groups"""+position+
            ' ORDER BY latest_ns DESC,group_key DESC LIMIT %s',params+pos+[self.config.page_size+1])
        visible=groups[:self.config.page_size]
        if visible:
            # Three cases per group keep the page bounded. An explicit link
            # opens every case in that group with ordinary case pagination.
            per_group=1 if view=='all' else 3
            memberships=self.many(cte+"""SELECT * FROM(SELECT *,row_number() OVER(
                PARTITION BY group_key ORDER BY window_ns DESC,case_key DESC) AS position
                FROM eligible WHERE group_key=ANY(%s)) q WHERE position<=%s
                ORDER BY window_ns DESC,case_key DESC""",params+[[g['group_key'] for g in visible],per_group])
            keys=list({m['case_key'] for m in memberships})
            rows=self.many('SELECT '+CASE_COLUMNS+' FROM userid.case_index c '+CASE_JOINS+
                ' WHERE c.source_scope=%s AND c.case_key=ANY(%s)',(self.scope,keys))
            base={r['case_key']:r for r in rows}
            # Service groups need a representative for that service, rather
            # than a different valid reason belonging to the same user case.
            if view=='services':
                joined=self.many(cte+"""SELECT e.group_key,e.case_key,p.body,p.verdict FROM eligible e
                    JOIN userid.case_index c ON c.source_scope=%s AND c.case_key=e.case_key
                    JOIN LATERAL(SELECT f.body,v.verdict """+MEMBERS+' AND '+SERVICE+"""=e.group_key
                    ORDER BY (v.verdict='CONFIRMED') DESC NULLS LAST,f.finding_key LIMIT 1) p ON true
                    WHERE e.group_key=ANY(%s) AND e.case_key=ANY(%s)""",
                    params+[self.scope,[g['group_key'] for g in visible],keys])
                reps={(r['group_key'],r['case_key']):r for r in joined}
            else:
                self.primary_rows(rows,filters.service);reps={}
            for g in visible:
                g['items']=[]
                for m in memberships:
                    if m['group_key']!=g['group_key']:continue
                    row=dict(base[m['case_key']])
                    if view=='services':
                        p=reps[(g['group_key'],m['case_key'])];row['primary']=p['body'];row['primary_verdict']=p['verdict']
                        row['preview']={k:p['body'][k] for k in PREVIEW};row['services']=[g['group_key']]
                    item=summary(row,self.config);item['primary']=row['primary'];item['primary_verdict']=row['primary_verdict']
                    item['network_ips']=row.get('network_ips',[])
                    g['items'].append(item)
                g['user_id']=g['items'][0]['identity']['user_id'] if view=='users' else None
        nxt=self.cursors.encode(ctx,[str(visible[-1]['latest_ns']),visible[-1]['group_key']]) if len(groups)>len(visible) else None
        return dict(groups=visible,filters=asdict(filters),view=view,next_cursor=nxt)
