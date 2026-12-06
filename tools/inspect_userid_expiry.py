"""Read-only plans for the exact failed EXPIRY1 UPDATE and a target-only form.

No ANALYZE execution of UPDATE, source capture, retry allowance, worker or
configuration changes. SQL text, predicate values and credentials stay private.
"""
import argparse
import json
from pathlib import Path
import re
import sys

PACKAGE='e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73'


def candidate(sql):
    guard='r.source_scope=%s AND r.ctid=ANY'
    if sql.count(guard)!=1:raise ValueError('EXACT_EXPIRY_TARGET_REQUIRED')
    return sql.replace(guard,'r.ctid=ANY')


def nodes(plan):
    result=[]
    def visit(node):
        if len(result)>=40:return
        result.append({k:node[k] for k in ('Node Type','Operation','Join Type','Relation Name',
            'Index Name','Plan Rows','Startup Cost','Total Cost') if k in node})
        for child in node.get('Plans',[]):visit(child)
    visit(plan)
    return result


def error(exc):
    result=dict(error_type=type(exc).__name__)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):result['sqlstate']=state
    return result


def inspect(db,scope,seal,seal_read,batch):
    conn=db.conn
    if conn.execute('SHOW transaction_read_only').fetchone()['transaction_read_only']!='on':
        raise ValueError('READ_ONLY_SESSION_REQUIRED')
    source=conn.execute('SELECT next_ns FROM userid.sources WHERE source_scope=%s',(scope,)).fetchone()
    if not source:raise ValueError('EXISTING_SOURCE_REQUIRED')
    watermark=source['next_ns']+300_000_000_000
    result=dict(status='READ_ONLY_EXPIRY_TARGET_PROFILE',database_mutated=False,workers_changed=False,
        source_attempt_consumed=False,elasticsearch_contacted=False,raw_sql_or_values_printed=False,
        plans_are_estimates_only=True,update_executed=False,source_next_ns=str(source['next_ns']),batch=batch)
    result['settings']={r['name']:r['setting'] for r in conn.execute("""SELECT name,setting FROM pg_settings
        WHERE name=ANY(%s) ORDER BY name""",(['server_version_num','statement_timeout','lock_timeout','jit','work_mem'],)).fetchall()}
    result['tables']=conn.execute("""SELECT s.relname,c.reltuples::bigint AS estimated_rows,
        s.n_live_tup,s.n_dead_tup,s.n_mod_since_analyze,s.last_analyze::text,s.last_autoanalyze::text,
        pg_total_relation_size(s.relid) AS total_bytes FROM pg_stat_user_tables s
        JOIN pg_class c ON c.oid=s.relid WHERE s.schemaname='userid'
        AND s.relname IN ('requests','behaviors') ORDER BY s.relname""").fetchall()
    result['indexes']=conn.execute("""SELECT ci.relname AS name,i.indisvalid,i.indisready,
        ci.reltuples::bigint AS estimated_rows FROM pg_index i JOIN pg_class ci ON ci.oid=i.indexrelid
        WHERE i.indrelid IN ('userid.requests'::regclass,'userid.behaviors'::regclass) ORDER BY ci.relname""").fetchall()
    result['plans']={}
    args=(scope,watermark,batch)
    for name,query,params in [('current_update',seal,args+(scope,)),('current_read_proxy',seal_read,args+(scope,)),
                              ('candidate_update',candidate(seal),args)]:
        try:
            value=conn.execute('EXPLAIN (ANALYZE FALSE,FORMAT JSON) '+query,params).fetchone()['QUERY PLAN'][0]
            result['plans'][name]=dict(status='ESTIMATED',nodes=nodes(value['Plan']))
        except Exception as exc:result['plans'][name]=dict(status='UNMEASURED',failure=error(exc))
    try:
        value=conn.execute("""SELECT count(*) AS observed FROM(SELECT 1 FROM userid.requests
            WHERE source_scope=%s AND lifecycle='OPEN' AND deadline_ns<=%s LIMIT %s) q""",args[:2]+(batch+1,)).fetchone()
        result['due_open']=dict(observed=value['observed'],capped=value['observed']>batch)
    except Exception as exc:result['due_open']=dict(status='UNMEASURED',failure=error(exc))
    return result


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);a=p.parse_args(argv)
    db=None
    try:
        path=Path(a.config).resolve();body=json.loads(path.read_bytes().decode('utf-8-sig'))
        root=Path(body['runtime']['code_root']).resolve();sys.path.insert(0,str(root))
        from userid_product.runtime.version import verify
        if verify(root)['source_sha256']!=PACKAGE:raise ValueError('ACCEPTED_EXPIRY1_REQUIRED')
        from userid_product.runtime.config import Settings
        from userid_product.storage import Database
        from userid_product.storage.protocol import StorageLimits
        from userid_product.storage.repository import EXPIRY_SEAL,EXPIRY_SEAL_READ
        cfg=Settings.load(path)
        db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
                    read_only=True,connect_timeout=3,statement_ms=3000,lock_ms=150)
        value=inspect(db,cfg.scope,EXPIRY_SEAL,EXPIRY_SEAL_READ,StorageLimits().expiry_batch)
    except Exception as exc:value=dict(status='READ_ONLY_EXPIRY_PROFILE_NOT_COMPLETE',failure=error(exc),database_mutated=False)
    finally:
        if db:db.close()
    print(json.dumps(value,ensure_ascii=True,indent=2))


if __name__=='__main__':main()
