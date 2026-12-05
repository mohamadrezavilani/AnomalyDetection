"""Bounded read-only diagnosis of a stopped accepted collector.

No source reads, retries, worker controls, DDL, ANALYZE or evidence exports.
Only PostgreSQL metadata, reduced planner estimates and redacted log labels
are printed. Raw SQL, parameters, user identities and log text stay private.
"""
import argparse
import csv
import io
import json
from pathlib import Path
import re
import sys

COLLECTOR_SHA = 'fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20'
LOG_BYTES = 2 * 1024 * 1024
TABLES = ('windows', 'requests', 'behaviors', 'source_documents', 'request_fragments',
          'behavior_history', 'behavior_changes', 'analysis_windows', 'analysis_entities')


def failure(exc):
    result = dict(error_type=type(exc).__name__)
    state = getattr(exc, 'sqlstate', None)
    if isinstance(state, str) and re.fullmatch('[A-Z0-9]{5}', state): result['sqlstate'] = state
    if isinstance(exc, ValueError) and re.fullmatch('[A-Z0-9_]{1,100}', str(exc)): result['code'] = str(exc)
    return result


def operation(statement):
    q = ' '.join((statement or '').lower().split())
    if q.startswith('explain'): return 'INSPECTION_PLAN_ONLY'
    if 'with due as' in q and 'update userid.requests' in q: return 'SEAL_COMPLETE_REQUESTS'
    if 'userid.requests r join userid.behaviors b' in q:
        return 'EXPIRE_PENDING_REQUESTS' if 'deadline_ns' in q else 'LOOKUP_EXISTING_REQUESTS'
    if 'delete from userid.source_documents' in q: return 'PURGE_DOCUMENT_MANIFESTS'
    if 'delete from userid.request_fragments' in q: return 'PURGE_REQUEST_FRAGMENTS'
    if 'userid_incoming_documents' in q: return 'CHECK_OR_INSERT_DOCUMENT_MANIFESTS'
    if 'userid_prepared_requests' in q: return 'PERSIST_REQUESTS'
    if 'userid_prepared_behaviors' in q: return 'PERSIST_BEHAVIORS'
    if 'with recursive affected' in q: return 'INVALIDATE_DEPENDENT_WINDOWS'
    if 'insert into userid.windows' in q: return 'PUBLISH_WINDOW_ROW'
    if 'update userid.sources' in q: return 'ADVANCE_SOURCE_CURSOR'
    return 'OTHER_USERID_STATEMENT' if 'userid.' in q else 'UNCLASSIFIED'


def cancellation(message):
    text = (message or '').lower()
    if 'canceling statement due to statement timeout' in text: return 'STATEMENT_TIMEOUT'
    if 'canceling statement due to user request' in text: return 'CANCEL_REQUEST'
    return 'CANCELLATION_REASON_NOT_IDENTIFIED'


def timestamp(text):
    found = re.match(r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?: ?(?:Z|UTC|GMT|[+-]\d{2}(?::?\d{2})?))?', str(text))
    return found[0] if found else None


def log_labels(text, kind, database):
    """Allowlisted output only; never return messages, statements or prefixes."""
    result = []
    def add(message, statement, at, pid, attributed, sqlstate=None):
        cause = cancellation(message)
        if sqlstate != '57014' and cause == 'CANCELLATION_REASON_NOT_IDENTIFIED': return
        label = operation(statement)
        if label in ('UNCLASSIFIED', 'INSPECTION_PLAN_ONLY'): return
        result.append(dict(time=timestamp(at), backend_pid=int(pid) if str(pid).isdigit() else None,
                           operation=label, cause=cause, database_attribution_proved=attributed))
    if kind == 'jsonlog':
        for line in text.splitlines():
            try: row = json.loads(line)
            except (ValueError, TypeError): continue
            if not isinstance(row, dict) or row.get('dbname') != database: continue
            add(row.get('message'), row.get('statement'), row.get('timestamp'), row.get('pid'),
                True, row.get('state_code'))
    elif kind == 'csvlog':
        try:
            for row in csv.reader(io.StringIO(text)):
                if len(row) < 20 or row[2] != database: continue
                add(row[13], row[19], row[0], row[3], True, row[12])
        except csv.Error: pass
    else:
        events = []
        header = re.compile(r'^(?P<prefix>\d{4}-\d\d-\d\d.*?\[(?P<pid>\d+)\].*?)\b(?P<level>ERROR|STATEMENT|DETAIL|CONTEXT|LOG|HINT|WARNING):\s*(?P<body>.*)$')
        for line in text.splitlines():
            match = header.match(line)
            if match: events.append(match.groupdict())
            elif events and len(events[-1]['body']) < 65536: events[-1]['body'] += '\n' + line
        errors = {}
        for event in events:
            pid = event['pid']
            if event['level'] == 'ERROR': errors[pid] = event
            elif event['level'] == 'STATEMENT' and pid in errors:
                error = errors.pop(pid)
                attributed = bool(re.search(r'(?<![A-Za-z0-9_])' + re.escape(database) + r'(?![A-Za-z0-9_])', error['prefix']))
                add(error['body'], event['body'], error['prefix'], pid, attributed)
    return result[-12:]


def recent_log(conn, database):
    for kind in ('jsonlog', 'stderr', 'csvlog'):
        path = conn.execute('SELECT pg_current_logfile(%s) AS path', (kind,)).fetchone()['path']
        if not path: continue
        row = conn.execute('SELECT size FROM pg_stat_file(%s,true)', (path,)).fetchone()
        if not row or row['size'] is None: return dict(status='LOG_NOT_AVAILABLE')
        size = row['size']; start = max(0, size - LOG_BYTES)
        data = conn.execute('SELECT pg_read_binary_file(%s,%s,%s,true) AS body',
                            (path, start, min(size, LOG_BYTES))).fetchone()['body']
        if data is None: return dict(status='LOG_NOT_AVAILABLE')
        text = bytes(data).decode('utf-8', errors='replace')
        if start: text = text.partition('\n')[2]
        return dict(status='BOUNDED_LOG_READ', format=kind, bytes_read=len(data),
                    tail_only=True, cancellations=log_labels(text, kind, database))
    return dict(status='CURRENT_LOG_NOT_AVAILABLE', cancellations=[])


def reduced_plan(plan):
    remaining = [40]
    def visit(node):
        remaining[0] -= 1
        result = {k: node[k] for k in ('Node Type', 'Join Type', 'Relation Name', 'Index Name', 'Plan Rows', 'Total Cost') if k in node}
        if node.get('Plans') and remaining[0] > 0:
            result['Plans'] = []
            for child in node['Plans']:
                if remaining[0] <= 0: break
                result['Plans'].append(visit(child))
        return result
    return visit(plan)


def inspect(conn, scope, database):
    if conn.execute('SHOW transaction_read_only').fetchone()['transaction_read_only'] != 'on':
        raise ValueError('READ_ONLY_SESSION_REQUIRED')
    result = dict(status='READ_ONLY_INGEST_DIAGNOSTICS', database_mutated=False,
                  workers_changed=False, source_attempt_consumed=False, elasticsearch_contacted=False,
                  raw_sql_or_logs_printed=False, private_configuration_printed=False,
                  plans_are_estimates_only=True, worker_statement_budget_ms_from_pinned_code=60000)
    def section(name, function):
        try: result[name] = function()
        except Exception as exc: result[name] = dict(status='UNAVAILABLE', failure=failure(exc))
    section('recent_log', lambda: recent_log(conn, database))
    section('settings', lambda: {row['name']: row['setting'] for row in conn.execute("""SELECT name,setting FROM pg_settings
        WHERE name = ANY(%s) ORDER BY name""", (['server_version_num', 'transaction_read_only', 'statement_timeout',
        'lock_timeout', 'work_mem', 'shared_buffers', 'effective_cache_size', 'random_page_cost', 'jit',
        'logging_collector', 'log_destination', 'log_min_error_statement', 'log_error_verbosity'],)).fetchall()})
    source = conn.execute('SELECT next_ns,pending_wait_windows FROM userid.sources WHERE source_scope=%s', (scope,)).fetchone()
    if not source: raise ValueError('EXISTING_SOURCE_REQUIRED')
    result['source'] = dict(next_ns=str(source['next_ns']), pending_wait_windows=source['pending_wait_windows'])
    section('windows', lambda: conn.execute("""SELECT count(*) AS windows,count(*) FILTER(WHERE dirty_version>acked_version)
        AS pending FROM userid.windows WHERE source_scope=%s""", (scope,)).fetchone())
    section('table_statistics', lambda: [dict(row) for row in conn.execute("""SELECT s.relname AS relation,
        c.reltuples::bigint AS estimated_rows,s.n_live_tup,s.n_dead_tup,s.n_mod_since_analyze,
        s.last_analyze::text,s.last_autoanalyze::text,s.last_autovacuum::text,
        pg_total_relation_size(s.relid) AS total_bytes
        FROM pg_stat_user_tables s JOIN pg_class c ON c.oid=s.relid
        WHERE s.schemaname='userid' AND s.relname=ANY(%s) ORDER BY s.relname""", (list(TABLES),)).fetchall()])
    def activity():
        rows = conn.execute("""SELECT pid,state,wait_event_type,wait_event,
            extract(epoch FROM clock_timestamp()-query_start)::float AS query_seconds,
            cardinality(pg_blocking_pids(pid)) AS blockers,query
            FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()
            AND application_name='P24.UserID.storage' ORDER BY query_start LIMIT 12""").fetchall()
        return [{**{k: row[k] for k in ('pid','state','wait_event_type','wait_event','query_seconds','blockers')},
                 'operation': operation(row['query'])} for row in rows]
    section('activity', activity)
    watermark = source['next_ns'] + 300_000_000_000
    cutoff = watermark - source['pending_wait_windows'] * 300_000_000_000
    queries = {
        'seal_complete_requests': ("""WITH due AS(SELECT r.source_scope,r.request_id FROM userid.requests r
            JOIN userid.behaviors b USING(source_scope,behavior_key) WHERE r.source_scope=%s AND r.lifecycle='OPEN'
            AND r.deadline_ns<=%s AND b.body->>'state'<>'PENDING' ORDER BY r.deadline_ns,r.request_id LIMIT %s)
            UPDATE userid.requests r SET state=NULL,lifecycle='SEALED' FROM due
            WHERE r.source_scope=due.source_scope AND r.request_id=due.request_id RETURNING 1""", (scope,watermark,60000)),
        'expire_pending_requests': ("""SELECT r.*,b.body FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
            WHERE r.source_scope=%s AND r.lifecycle='OPEN' AND r.deadline_ns<=%s ORDER BY r.deadline_ns,r.request_id LIMIT %s""", (scope,watermark,60000)),
        'purge_document_manifests': ("""WITH old AS(SELECT document_key FROM userid.source_documents
            WHERE source_scope=%s AND window_ns<=%s ORDER BY window_ns,document_key LIMIT %s)
            ,gone AS(DELETE FROM userid.source_documents d USING old WHERE d.source_scope=%s AND d.document_key=old.document_key RETURNING 1)
            SELECT count(*) AS n FROM gone""", (scope,cutoff,1000000,scope)),
        'purge_request_fragments': ("""WITH old AS(SELECT window_ns,request_id FROM userid.request_fragments
            WHERE source_scope=%s AND window_ns<=%s ORDER BY window_ns,request_id LIMIT %s)
            DELETE FROM userid.request_fragments f USING old WHERE f.source_scope=%s AND f.window_ns=old.window_ns AND f.request_id=old.request_id""", (scope,cutoff,60000,scope)),
    }
    for name, (statement, params) in queries.items():
        def explain(statement=statement, params=params):
            plan = conn.execute('EXPLAIN (ANALYZE FALSE, FORMAT JSON) ' + statement, params).fetchone()['QUERY PLAN'][0]['Plan']
            return reduced_plan(plan)
        section('plan_' + name, explain)
    def lookup_plan():
        # A representative recent published sample, never the failed source
        # input. Identifiers remain private and all plan conditions are dropped.
        rows = conn.execute("""SELECT request_id FROM userid.requests WHERE source_scope=%s
            AND logical_window_ns>=%s ORDER BY logical_window_ns,behavior_key LIMIT 8192""",
                            (scope, source['next_ns'] - 600_000_000_000)).fetchall()
        if not rows: return dict(status='NO_RECENT_PUBLISHED_SAMPLE')
        statement = """SELECT r.*,b.body FROM userid.requests r JOIN userid.behaviors b
            USING(source_scope,behavior_key) WHERE r.source_scope=%s AND r.request_id=ANY(%s)"""
        plan = conn.execute('EXPLAIN (ANALYZE FALSE, FORMAT JSON) ' + statement,
                            (scope, [row['request_id'] for row in rows])).fetchone()['QUERY PLAN'][0]['Plan']
        return dict(sample_count=len(rows), sample_is_failed_input=False, plan=reduced_plan(plan))
    section('plan_lookup_existing_requests', lookup_plan)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    args = parser.parse_args(argv)
    db = None
    try:
        path = Path(args.config).resolve()
        body = json.loads(path.read_text(encoding='utf-8-sig'))
        root = Path(body['runtime']['code_root']).resolve()
        sys.path.insert(0, str(root))
        from userid_product.runtime.version import verify
        if verify(root)['source_sha256'] != COLLECTOR_SHA: raise ValueError('ACCEPTED_COLLECTOR_PACKAGE_REQUIRED')
        from userid_product.runtime.config import Settings
        from userid_product.storage import Database
        cfg = Settings.load(path)
        db = Database(cfg.secrets()['database'], expected_database=cfg.runtime['database_name'],
                      instance_id=cfg.instance, read_only=True, connect_timeout=3, statement_ms=3000, lock_ms=150)
        result = inspect(db.conn, cfg.scope, cfg.runtime['database_name'])
    except Exception as exc:
        result = dict(status='READ_ONLY_INGEST_DIAGNOSTICS_NOT_COMPLETE', failure=failure(exc),
                      database_mutated=False, workers_changed=False, source_attempt_consumed=False)
    finally:
        if db: db.close()
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 2 if result['status'].endswith('NOT_COMPLETE') else 0


if __name__ == '__main__': raise SystemExit(main())
