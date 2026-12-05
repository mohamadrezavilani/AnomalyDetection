"""Bounded read-only profiling of the installed behavior reader; no raw evidence.

Each page keeps its normal aggregate budget. Separate diagnostic EXPLAIN/count
queries are read only and capped at 20 seconds each. No worker control, DDL,
source access, secrets, SQL text or query parameters are exported.
"""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta
import json
from pathlib import Path
import re
import sys
import time
from zoneinfo import ZoneInfo


def failure(exc):
    out = {'error_type': type(exc).__name__}
    state = getattr(exc, 'sqlstate', None)
    if state and re.fullmatch('[A-Z0-9]{5}', state): out['sqlstate'] = state
    code = getattr(exc, 'code', '')
    if code and re.fullmatch('[A-Z0-9_]{1,100}', code): out['code'] = code
    return out


def phase(sql):
    s = ' '.join(sql.split())
    if 'FROM userid.requests r JOIN userid.behaviors b' in s: return 'key_search'
    if "body->>'request_id' AS request_id" in s: return 'detail_fetch'
    if 'userid.windows' in s: return 'coverage_or_latest'
    return 'metadata'


def reduced_plan(raw):
    scans = []
    def visit(node):
        scans.append({k: node[k] for k in ('Node Type', 'Relation Name', 'Index Name',
            'Actual Rows', 'Actual Loops', 'Rows Removed by Filter', 'Sort Method',
            'Shared Hit Blocks', 'Shared Read Blocks', 'Temp Read Blocks', 'Temp Written Blocks') if k in node})
        for child in node.get('Plans', []): visit(child)
    visit(raw['Plan'])
    return dict(execution_ms=raw.get('Execution Time'), planning_ms=raw.get('Planning Time'), nodes=scans[:60])


def trace_labels(path, reference):
    if not path.is_file(): return {'status': 'LOG_NOT_FOUND'}
    with path.open('rb') as handle:
        handle.seek(max(0, path.stat().st_size - 2*1024*1024))
        tail = handle.read(2*1024*1024).decode('utf-8', errors='replace')
    labels = []
    for line in tail.splitlines():
        if 'ref='+reference not in line: continue
        labels.append({k: v for k, v in re.findall(
            r'\b(endpoint|code|sqlstate|phase|elapsed_ms)=([A-Za-z0-9_.-]+)', line)})
    return {'status': 'FOUND' if labels else 'NOT_IN_BOUNDED_TAIL', 'labels': labels[-8:]}


def inspect(cfg, date, reference):
    from userid_product.storage import Database
    from userid_product.web.config import WebConfig
    from userid_product.web.query import Cursors
    from userid_product.web.repository import Reader
    private = cfg.secrets()
    web = WebConfig(cfg.runtime['database_name'], cfg.instance, cfg.scope, reviewer=cfg.body['reviewer'])
    low = datetime.strptime(date, '%Y-%m-%d').replace(tzinfo=ZoneInfo('Asia/Tehran'))
    high = low + timedelta(days=1)
    args = {'from': low.strftime('%Y-%m-%dT%H:%M:%S'), 'to': high.strftime('%Y-%m-%dT%H:%M:%S')}
    start, end = int(low.timestamp())*10**9, int(high.timestamp())*10**9

    @contextmanager
    def session(ms=20000):
        db = Database(private['database'], expected_database=web.database, instance_id=web.instance_id,
                      read_only=True, statement_ms=ms, lock_ms=150, connect_timeout=2)
        try:
            with db.conn.transaction():
                db.conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                yield db
        finally: db.close()

    class Measured(Reader):
        def execute(self, sql, args=()):
            label = phase(sql); began = time.monotonic()
            if label == 'key_search': self.key_query = (sql, args)
            try: return super().execute(sql, args)
            finally: self.timings.append(dict(phase=label, seconds=round(time.monotonic()-began, 6)))

    from userid_product.runtime import BUILD
    from userid_product.web import explorer
    out = dict(status='READ_ONLY_USERID_WEB_PROFILE', runtime_build=BUILD,
        unknown_definition='DESTINATION_ABSENT' if hasattr(explorer,'DESTINATION') else 'UNKNOWN_ROLE_WITHOUT_REQUESTED_DESTINATION',
        date=date, timezone='Asia/Tehran',
        page_budget_ms=web.read_budget_ms, diagnostic_statement_budget_ms=20000,
        database_mutated=False, workers_changed=False, tasks_changed=False, source_attempt_consumed=False,
        elasticsearch_contacted=False, private_contents_printed=False,
        trace=trace_labels(cfg.data/'logs'/'web.log', reference), pages={})
    with session() as db:
        out['coverage'] = db.conn.execute("""SELECT count(*) AS windows,
            count(*) FILTER(WHERE certificate->>'complete'='true') AS complete_windows,
            min(start_ns)::text AS first_window_ns,max(end_ns)::text AS last_window_end_ns,
            sum((certificate->>'source_records')::bigint)::text AS raw_documents
            FROM userid.windows WHERE source_scope=%s AND start_ns>=%s AND start_ns<%s""",
            (cfg.scope, start, end)).fetchone()
        out['coverage']['expected_windows'] = 288
        out['coverage']['range_fully_covered'] = out['coverage']['complete_windows'] == 288
        out['source'] = db.conn.execute('SELECT next_ns::text,publication_epoch FROM userid.sources WHERE source_scope=%s', (cfg.scope,)).fetchone()
    for selection in ('all', 'attempts', 'unknown'):
        timings=[]; reader=None; page={'query_phases': timings}
        began=time.monotonic()
        try:
            with session(web.read_budget_ms) as db:
                # Set before Reader.__init__, which performs one metadata query.
                reader=Measured.__new__(Measured);reader.timings=timings;reader.key_query=None
                secret=private['web_secret']
                reader.__init__(db, web, Cursors(secret.encode() if isinstance(secret,str) else secret))
                result=reader.behaviors(dict(args, scope=selection))
                page.update(status='READ_OK', displayed_rows=len(result['items']), has_next=bool(result['next_cursor']))
        except Exception as exc: page.update(status='READ_FAILED', failure=failure(exc))
        page['seconds']=round(time.monotonic()-began, 6)
        query=reader.key_query if reader else None
        if query:
            sql, params=query
            try:
                with session() as db:
                    raw=db.conn.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, params).fetchone()['QUERY PLAN'][0]
                    page['plan']=reduced_plan(raw)
            except Exception as exc: page['plan']=dict(status='UNMEASURED', failure=failure(exc))
            try:
                # The captured installed SELECT has one trailing page LIMIT.
                base=sql.rsplit(' ORDER BY ', 1)[0]
                base=base[base.index('FROM userid.requests r'):]
                with session() as db:
                    began=time.monotonic()
                    count=db.conn.execute('SELECT count(*) AS n '+base, params[:-1]).fetchone()['n']
                    page['reference_count']=dict(status='MEASURED', requests=count, seconds=round(time.monotonic()-began, 6))
            except Exception as exc: page['reference_count']=dict(status='UNMEASURED', failure=failure(exc))
        out['pages'][selection]=page
    return out


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', required=True);p.add_argument('--output', required=True)
    p.add_argument('--date', default='2026-11-26');p.add_argument('--reference', default='ab0a394d')
    a=p.parse_args(argv)
    if not re.fullmatch('[a-f0-9]{8}', a.reference): p.error('invalid reference')
    try:
        path=Path(a.config).resolve();body=json.loads(path.read_text(encoding='utf-8-sig'))
        sys.path.insert(0, str(Path(body['runtime']['code_root']).resolve()))
        from userid_product.runtime.config import Settings
        result=inspect(Settings.load(path), a.date, a.reference)
    except Exception as exc: result=dict(status='READ_ONLY_WEB_PROFILE_FAILED', failure=failure(exc), workers_changed=False)
    output=Path(a.output).resolve();output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, ensure_ascii=True, indent=2), encoding='utf-8')
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 0 if result['status']=='READ_ONLY_USERID_WEB_PROFILE' else 1


if __name__=='__main__': raise SystemExit(main())
