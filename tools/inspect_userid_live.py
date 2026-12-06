"""Bounded read-only samples of the active EXPIRY2 ingest and its database work.

No live checkpoint/heartbeat files, source calls, retry grants or worker controls.
SQL and command arguments are classified in memory and never exported.
"""
import argparse
import json
from pathlib import Path
import re
import sys
import time

PACKAGE='c659b1eab5843f8ca40e5b149ca591ca7f36a20a2c008fce7a0a559fee62c80f'
PACKAGES={PACKAGE,'09cb740a76b668f5e011192eb1c939f3ce6dded7973c0078214a2ea8563494fe'}
LOG_BYTES=262144


def failure(exc):
    result=dict(error_type=type(exc).__name__)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):result['sqlstate']=state
    if isinstance(exc,ValueError) and re.fullmatch('[A-Z][A-Z0-9_]{1,99}',str(exc)):result['code']=str(exc)
    return result


def operation(statement):
    q=' '.join((statement or '').lower().split())
    if q.startswith('copy userid.behavior_changes '):return 'WRITE_CHANGE_HISTORY_BATCH'
    if q.startswith('copy userid.behavior_history '):return 'WRITE_BEHAVIOR_HISTORY_BATCH'
    if q.startswith('select r.request_id') and "b.body->>'state'<>'pending'" in q:return 'SELECT_EXPIRY_TARGETS'
    if q.startswith('update userid.requests set state=null') and 'request_id=any' in q:return 'SEAL_EXPIRY_BATCH'
    if q.startswith('select r.*,b.body') and 'deadline_ns' in q:return 'READ_REMAINING_EXPIRED_REQUESTS'
    if 'pg_advisory' in q:return 'DATABASE_LEASE_OR_SOURCE_LOCK'
    if q=='select 1':return 'LEASE_HEARTBEAT'
    if q.startswith('commit'):return 'COMMIT'
    if q.startswith('rollback'):return 'ROLLBACK'
    from tools.inspect_userid_ingest import operation as original
    return original(q)


def process_sample(cfg):
    import psutil
    from tools.install_userid_web import role_status
    role=role_status(cfg,'ingest')
    public=dict(running=role['running'],pid=role.get('pid'))
    ports=set()
    if role['running']:
        try:
            p=psutil.Process(role['pid']);cpu=p.cpu_times();io=p.io_counters()
            public.update(cpu_seconds=round(cpu.user+cpu.system,3),rss_bytes=p.memory_info().rss,
                io_read_bytes=io.read_bytes,io_write_bytes=io.write_bytes,
                io_read_count=io.read_count,io_write_count=io.write_count,threads=p.num_threads())
            try:ports={c.laddr.port for c in p.net_connections(kind='tcp') if c.laddr and c.raddr}
            except psutil.Error as exc:public['connection_observation']=failure(exc)
        except psutil.Error as exc:public['resource_observation']=failure(exc)
    return public,ports


def activity(conn,ports):
    rows=conn.execute("""SELECT pid,state,wait_event_type,wait_event,client_port,
        extract(epoch FROM clock_timestamp()-query_start)::float AS query_seconds,
        extract(epoch FROM clock_timestamp()-xact_start)::float AS transaction_seconds,
        pg_blocking_pids(pid) AS blocking_pids,query
        FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()
        AND application_name='P24.UserID.storage'
        ORDER BY (state='active') DESC,query_start LIMIT 24""").fetchall()
    result=[]
    for row in rows:
        own=row['client_port'] in ports
        if not own and row['state'] not in ('active','idle in transaction','idle in transaction (aborted)'):continue
        item={k:row[k] for k in ('pid','state','wait_event_type','wait_event','blocking_pids')}
        for key in ('query_seconds','transaction_seconds'):
            item[key]=round(row[key],3) if row[key] is not None else None
        item.update(ingest_connection=own,operation=operation(row['query']))
        result.append(item)
    return result


def log_tail(path):
    if not path.exists():return []
    # This append-only log is not a runtime control file. Close it before parsing.
    with path.open('rb') as f:
        f.seek(0,2);size=f.tell();f.seek(max(0,size-LOG_BYTES));raw=f.read(LOG_BYTES)
    found=[]
    for line in raw.decode('utf-8',errors='replace').splitlines():
        try:value=json.loads(line)
        except ValueError:continue
        if not isinstance(value,dict) or value.get('status') not in (
            'INGEST_DIAGNOSTIC_READY','INGEST_DIAGNOSTIC_EXCEPTION','INGEST_DIAGNOSTIC_START_FAILED'):continue
        out=dict(status=value['status']);details=value.get('details',{})
        if isinstance(details,dict):
            for key,pattern in (('error_type',r'[A-Za-z][A-Za-z0-9_]{0,80}'),('sqlstate',r'[A-Z0-9]{5}'),('code',r'[A-Z0-9_]{1,100}')):
                if isinstance(details.get(key),str) and re.fullmatch(pattern,details[key]):out[key]=details[key]
            frames=[]
            for frame in details.get('frames',[]) if isinstance(details.get('frames',[]),list) else []:
                if (isinstance(frame,dict) and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*\.py',str(frame.get('file','')))
                    and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',str(frame.get('function','')))
                    and type(frame.get('line')) is int):
                    frames.append({k:frame[k] for k in ('file','function','line')})
            if frames:out['frames']=frames[-10:]
        found.append(out)
    return found[-6:]


def inspect(conn,scope,*,reader,samples=3,interval=5,sleep=time.sleep):
    if conn.execute('SHOW transaction_read_only').fetchone()['transaction_read_only']!='on':
        raise ValueError('READ_ONLY_SESSION_REQUIRED')
    result=dict(status='READ_ONLY_LIVE_INGEST_SAMPLES',database_mutated=False,workers_changed=False,
        source_attempt_consumed=False,elasticsearch_contacted=False,live_control_files_opened=False,
        raw_sql_or_command_arguments_printed=False,samples=[])
    for i in range(samples):
        observed=dict(sample=i+1,observed_at_ns=str(time.time_ns()))
        try:observed['process'],ports=reader()
        except Exception as exc:observed['process']=dict(failure=failure(exc));ports=set()
        for key,function in (
            ('source',lambda:conn.execute('SELECT next_ns::text,publication_epoch FROM userid.sources WHERE source_scope=%s',(scope,)).fetchone()),
            ('windows',lambda:conn.execute('SELECT count(*) AS windows,count(*) FILTER(WHERE dirty_version>acked_version) AS pending FROM userid.windows WHERE source_scope=%s',(scope,)).fetchone()),
            ('activity',lambda:activity(conn,ports))):
            try:observed[key]=function()
            except Exception as exc:observed[key]=dict(failure=failure(exc))
        result['samples'].append(observed)
        if i+1<samples:sleep(interval)
    return result


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--config',required=True)
    args=parser.parse_args(argv);db=None
    try:
        path=Path(args.config).resolve();body=json.loads(path.read_text(encoding='utf-8-sig'))
        root=Path(body['runtime']['code_root']).resolve();sys.path.insert(0,str(root))
        from userid_product.runtime.version import verify
        if verify(root)['source_sha256'] not in PACKAGES:raise ValueError('PINNED_INGEST_RUNTIME_REQUIRED')
        from userid_product.runtime.config import Settings
        from userid_product.storage import Database
        cfg=Settings.load(path)
        db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
            read_only=True,statement_ms=3000,lock_ms=150,connect_timeout=3)
        result=inspect(db.conn,cfg.scope,reader=lambda:process_sample(cfg))
        try:result['recent_diagnostics']=log_tail(cfg.data/'logs/ingest.log')
        except Exception as exc:result['recent_diagnostics']=dict(failure=failure(exc))
    except Exception as exc:
        result=dict(status='READ_ONLY_LIVE_INGEST_NOT_COMPLETE',failure=failure(exc),database_mutated=False,
            workers_changed=False,source_attempt_consumed=False,live_control_files_opened=False)
    finally:
        if db:db.close()
    print(json.dumps(result,ensure_ascii=True,indent=2));return 2 if result['status'].endswith('NOT_COMPLETE') else 0


if __name__=='__main__':raise SystemExit(main())
