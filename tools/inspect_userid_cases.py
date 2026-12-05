"""Read-only staged cases page/profile, without opening a network listener.

Export only counts, HTTP/error labels, timings and reduced plans. Credentials,
SQL text, parameters, user identities, findings and raw logs stay private.
"""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import sys
import time


def stage(sql):
    q=' '.join(sql.split())
    if 'groups AS' in q:return 'case_groups'
    if 'row_number() OVER' in q:return 'group_members'
    if 'e.group_key,e.case_key,p.body' in q:return 'service_reasons'
    if 'case_projection_windows' in q:return 'projection_readiness'
    if 'case_index c' in q:return 'case_reasons_or_rows'
    return 'metadata'


def inspect(cfg):
    from userid_product.storage import Database
    from userid_product.web import create_app
    from userid_product.web.config import WebConfig
    from userid_product.web.query import Cursors
    from userid_product.web.repository import Gateway
    from tools.inspect_userid_web import reduced_plan,failure
    private=cfg.secrets();config=WebConfig(cfg.runtime['database_name'],cfg.instance,cfg.scope)
    secret=private['web_secret'];secret=secret.encode() if isinstance(secret,str) else secret
    gateway=Gateway(config,private['database'],Cursors(secret));observations=[];captured=[]
    class Observed:
        @contextmanager
        def session(self):
            with gateway.session() as reader:
                execute=reader.execute
                def measured(sql,args=()):
                    label=stage(sql);began=time.monotonic()
                    try:return execute(sql,args)
                    finally:
                        observations.append(dict(stage=label,seconds=round(time.monotonic()-began,6)))
                        if label!='metadata':captured.append((label,sql,args))
                reader.execute=measured
                yield reader
    app=create_app(config,private['database'],secret_key=secret,gateway=Observed())
    out=dict(status='READ_ONLY_CASES_PROFILE',database_mutated=False,workers_changed=False,tasks_changed=False,
             private_contents_printed=False,page_budget_ms=config.read_budget_ms,pages={})
    path=cfg.data/'logs/web.log';labels=[]
    if path.is_file():
        with path.open('rb') as f:
            f.seek(max(0,path.stat().st_size-1024*1024));tail=f.read().decode('utf-8',errors='replace')
        for line in tail.splitlines():
            if 'endpoint=cases ' in line:
                labels.append(dict(re.findall(r'\b(ref|endpoint|code|sqlstate|phase|elapsed_ms)=([A-Za-z0-9_.-]+)',line)))
    out['recent_cases_errors']=labels[-8:]
    for view in ('services','users','all'):
        observations.clear();captured.clear();began=time.monotonic()
        response=app.test_client().get('/cases',query_string={'view':view})
        text=response.get_data(as_text=True)
        code=next((x for x in ('READ_TIMEOUT','READ_MODEL_REBUILD_REQUIRED','RESPONSE_BUDGET','INTERNAL_ERROR','DATABASE_UNAVAILABLE') if x in text),None)
        page=dict(http_status=response.status_code,seconds=round(time.monotonic()-began,6),error_code=code,phases=list(observations))
        slow=max(captured,key=lambda item:max((o['seconds'] for o in observations if o['stage']==item[0]),default=0)) if captured else None
        if slow:
            db=Database(private['database'],expected_database=config.database,instance_id=config.instance_id,
                        read_only=True,statement_ms=20000,lock_ms=150,connect_timeout=2)
            try:
                raw=db.conn.execute('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+slow[1],slow[2]).fetchone()['QUERY PLAN'][0]
                page['plan']=dict(stage=slow[0],**reduced_plan(raw))
            except Exception as exc:page['plan']=dict(status='UNMEASURED',failure=failure(exc))
            finally:db.close()
        out['pages'][view]=page
    return out


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True);p.add_argument('--output',required=True)
    a=p.parse_args()
    try:
        raw=json.loads(Path(a.config).read_text(encoding='utf-8-sig'))
        sys.path.insert(0,str(Path(raw['runtime']['code_root']).resolve()))
        from userid_product.runtime.config import Settings
        out=inspect(Settings.load(a.config))
    except Exception as exc:out=dict(status='READ_ONLY_CASES_PROFILE_FAILED',error_type=type(exc).__name__)
    Path(a.output).write_text(json.dumps(out,ensure_ascii=True,indent=2),encoding='utf-8')
    print(json.dumps(out,ensure_ascii=True,indent=2))


if __name__=='__main__':main()
