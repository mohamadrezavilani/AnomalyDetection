"""Pinned EXPIRY2 ingest-only repair beside the existing analysis and web.

Plan by default. --apply builds a concurrent nonpending lookup index, qualifies
the new selector read-only, copies the stopped checkpoint with one audited
manual allowance, and launches only the new canonical ingest role. It preserves
the original configuration/checkpoint and workers, uses the existing database
and migrations, and never rewinds the source cursor.
"""
import argparse
from copy import deepcopy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import time
import uuid

RELEASE='c0352ae299667bcdc1094dfca859aee121471ff4'
OLD_SHA='e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73'
NEW_SHA='c659b1eab5843f8ca40e5b149ca591ca7f36a20a2c008fce7a0a559fee62c80f'
HELPER_SHA='74852e281b5f6c436002fb40f97db289be91c96f7b7006aaec866fd879a13693'
INDEX='userid_expiry_nonpending'
PREDICATE="body->>'state'<>'PENDING'"
SCRIPT=Path(__file__).resolve()


def load(helper,controller):
    helper=Path(helper).resolve()
    if hashlib.sha256(helper.read_bytes()).hexdigest()!=HELPER_SHA:raise ValueError('PINNED_RECOVERY_HELPER_REQUIRED')
    spec=importlib.util.spec_from_file_location('_expiry2_recovery',helper)
    h=importlib.util.module_from_spec(spec);spec.loader.exec_module(h)
    c=h.load_controller(controller);c.SCRIPT=SCRIPT;c.RELEASE=RELEASE
    return h,c


def progress(phase,**values):
    print(json.dumps(dict(status='EXPIRY2_UPGRADE_PROGRESS',phase=phase,**values)),flush=True)


def failure(exc,h=None):
    value=getattr(exc,'details',None)
    if isinstance(value,dict):return value
    result=h.exception_details(exc) if h else dict(error_type=type(exc).__name__)
    if isinstance(exc,ValueError) and re.fullmatch('[A-Z][A-Z0-9_]{1,99}',str(exc)):result['code']=str(exc)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):result['sqlstate']=state
    return result


def index_state(conn):
    row=conn.execute("""SELECT i.indisvalid,i.indisready,i.indislive,i.indisunique,i.indisprimary,
        i.indrelid='userid.behaviors'::regclass AS target,i.indnkeyatts,i.indnatts,am.amname,
        pg_get_expr(i.indpred,i.indrelid) AS predicate,pg_get_indexdef(i.indexrelid) AS definition
        FROM pg_index i JOIN pg_class cl ON cl.oid=i.indexrelid JOIN pg_am am ON am.oid=cl.relam
        WHERE i.indexrelid=to_regclass(%s)""",('userid.'+INDEX,)).fetchone()
    if row is None:
        if conn.execute('SELECT to_regclass(%s) AS name',('userid.'+INDEX,)).fetchone()['name']:
            raise ValueError('EXPIRY_INDEX_NAME_COLLISION')
        return None
    compact=lambda x:re.sub(r'[\s()]+','',x or '').replace('::text','')
    definitions={compact('CREATE INDEX '+INDEX+' ON '+table+' USING btree (source_scope,behavior_key)') for table in ('userid.behaviors','behaviors')}
    if (not row['target'] or row['indisunique'] or row['indisprimary'] or not row['indislive']
        or row['amname']!='btree' or row['indnkeyatts']!=2 or row['indnatts']!=2
        or compact(row['predicate'])!=compact(PREDICATE)
        or compact(row['definition'].split(' WHERE ',1)[0]) not in definitions):
        raise ValueError('EXPIRY_INDEX_DEFINITION_MISMATCH')
    return dict(valid=row['indisvalid'],ready=row['indisready'])


def ensure_index(cfg):
    from userid_product.storage import Database
    from userid_product.storage.database import lock_key
    db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
                statement_ms=60000,lock_ms=0)
    try:
        conn=db.conn
        if not conn.execute('SELECT pg_try_advisory_lock(%s) AS held',(lock_key('userid:expiry2:index'),)).fetchone()['held']:
            raise ValueError('EXPIRY_INDEX_SETUP_BUSY')
        before=index_state(conn)
        if before and before['valid'] and before['ready']:return dict(status='READY',changed=False)
        conn.execute("SET statement_timeout='10min'")
        conn.execute('REINDEX INDEX CONCURRENTLY userid.'+INDEX if before else
                     'CREATE INDEX CONCURRENTLY '+INDEX+' ON userid.behaviors(source_scope,behavior_key) WHERE '+PREDICATE)
        after=index_state(conn)
        if not after or not after['valid'] or not after['ready']:raise ValueError('EXPIRY_INDEX_NOT_READY')
        return dict(status='READY',changed=True)
    finally:db.close()


def selector_profile(cfg):
    from userid_product.storage import Database
    from userid_product.storage.repository import EXPIRY_SELECT
    from userid_product.storage.protocol import StorageLimits
    from tools.inspect_userid_ingest import reduced_plan
    db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
                read_only=True,statement_ms=20000,lock_ms=150)
    try:
        source=db.conn.execute('SELECT next_ns FROM userid.sources WHERE source_scope=%s',(cfg.scope,)).fetchone()
        args=(cfg.scope,source['next_ns']+300_000_000_000,StorageLimits().expiry_batch)
        began=time.monotonic()
        raw=db.conn.execute('EXPLAIN (ANALYZE TRUE,FORMAT JSON) '+EXPIRY_SELECT,args).fetchone()['QUERY PLAN'][0]
        return dict(status='MEASURED_READ_ONLY',seconds=time.monotonic()-began,selected=raw['Plan']['Actual Rows'],
                    plan=reduced_plan(raw['Plan']),source_next_ns=str(source['next_ns']),update_executed=False)
    finally:db.close()


def control(envelope,h,c):
    root=Path(envelope['root']).resolve();sys.path.insert(0,str(root));os.chdir(root)
    info=c.package_info(root);sha=envelope['sha'];action=envelope['action'];values=envelope['baseline']
    if sha not in (OLD_SHA,NEW_SHA) or info['package']['source_sha256']!=sha:raise ValueError('PINNED_RUNTIME_REQUIRED')
    if action=='package':return info
    from userid_product.runtime.config import Settings
    from userid_product.runtime import operations,processes
    cfg=Settings.load(envelope['config']);rows=c.process_rows()
    if action=='old':
        if sha!=OLD_SHA:raise ValueError('ORIGINAL_EXPIRY1_REQUIRED')
        processes.require_prepared(cfg);h.require_no_source(cfg,rows)
        if not c.role_status(cfg,'analysis',rows)['running']:raise ValueError('EXISTING_ANALYSIS_REQUIRED')
        with c.file_lock(cfg.data/'control.lock'):
            record,queue=c.stopped_ingest(cfg)
        if record.get('state')!='BLOCKED' or record.get('failure')!='POSTGRESQL_57014':raise ValueError('CANCELLED_INGEST_REQUIRED')
        return dict(**info,body=cfg.body,record=record,queue=queue,source=c.snapshot(cfg),others=h.other_roles(rows))
    if sha!=NEW_SHA or cfg.runtime['enabled_roles']!=['ingest'] or cfg.body['legacy'] is not None:
        raise ValueError('PINNED_INGEST_ONLY_CONFIGURATION_REQUIRED')
    if action=='index':return ensure_index(cfg)
    if action=='profile':return selector_profile(cfg)
    if action=='init':
        c.snapshot(cfg)
        cfg.data.mkdir(parents=True,exist_ok=True)
        for name in ('state','logs','backups'):(cfg.data/name).mkdir(exist_ok=True)
        expected=operations.owner(cfg,info['package']);prior=c.read(cfg.data/'owner.json')
        if prior is not None and prior!=expected:raise ValueError('NEW_INGEST_OWNER_MISMATCH')
        job=values['queue'];existing=c.read(cfg.data/'ingest.json')
        if existing is not None and existing!=job:raise ValueError('NEW_INGEST_CHECKPOINT_ALREADY_USED')
        if prior is None:c.save(cfg.data/'owner.json',expected)
        if existing is None:c.save(cfg.data/'ingest.json',job)
        if not (cfg.data/'desired.json').exists():c.save(cfg.data/'desired.json',dict(roles=[],restart_counts={}))
        return dict(status='INGEST_CONTROL_PREPARED')
    processes.require_prepared(cfg)
    current=c.role_status(cfg,'ingest',rows)
    if action=='status':
        result=dict(role=current,source=c.snapshot(cfg),others=h.other_roles(rows))
        if not current['running']:
            h.require_no_source(cfg,rows)
            result['record']=c.read(cfg.data/'state/ingest.json',{})
            result['queue']=c.read(cfg.data/'ingest.json',{})
        return result
    if action=='stop':
        with c.file_lock(cfg.data/'control.lock'):
            c.save(cfg.data/'desired.json',dict(roles=[],restart_counts={}))
            if current['running']:c.save(cfg.data/'state/ingest.stop.json',dict(token=current['token']))
        return dict(status='INGEST_STOP_REQUESTED')
    if action=='start':
        h.require_no_source(cfg,rows)
        folder=cfg.path.parent/'launch';folder.mkdir(mode=0o700)
        token=uuid.uuid4().hex;recovery_id=uuid.uuid4().hex
        c.save(cfg.data/'desired.json',dict(roles=['ingest'],restart_counts={}))
        child=h.start_ingest(cfg,c,folder,recovery_id,token)
        return dict(token=token,recovery_id=recovery_id,launcher_pid=child.pid)
    raise ValueError('EXPIRY2_ACTION_INVALID')


def apply_upgrade(config,helper,controller,*,apply=False,release=None,state=None,timeout=None):
    h,c=load(helper,controller)
    config=Path(config).resolve();original=c.read(config);old_root=Path(original['runtime']['code_root']).resolve()
    def call(root,cfg,sha,action,**kw):
        baseline=dict(helper=str(Path(helper).resolve()),controller=str(Path(controller).resolve()),**kw.pop('values',{}))
        return c.rpc(root,cfg,sha,action,baseline=baseline,**kw)
    new_root=Path(release).resolve() if release else old_root.parent/('userid-ingest-'+RELEASE[:7])
    state=Path(state).resolve() if state else config.parent/('ingest-expiry2-'+RELEASE[:7])
    new_config=state/'deployment.json';report=state/'Result.json'
    if apply and (state/'data/owner.json').exists():
        current=call(new_root,new_config,NEW_SHA,'status')
        if current['role']['running']:
            return dict(status='EXPIRY2_INGEST_ALREADY_RUNNING',active_ingest_config=str(new_config),source=current['source'],attempt_allowance_changed=False)
        if current.get('record'):raise ValueError('FIXED_INGEST_ALREADY_ATTEMPTED_SEND_REPORT')
    old=call(old_root,config,OLD_SHA,'old')
    result=dict(status='EXPIRY2_INGEST_UPGRADE_PLAN',release_commit=RELEASE,code_root=str(new_root),
        active_ingest_config=str(new_config),report=str(report),original_config_changed=False,
        original_checkpoint_changed=False,cursor_rewound=False,data_reset=False,model_changed=False,
        analysis_stop_requested=False,web_stop_requested=False,tasks_changed=False,operational_acceptance=False)
    if not apply:return result
    state.mkdir(parents=True,exist_ok=True,mode=0o700)
    with c.file_lock(state/'upgrade.lock'):
        try:
            progress('CHECKOUT_PINNED_INGEST')
            c.stage(new_root,'git');new=call(new_root,None,NEW_SHA,'package')
            if new['model']!=old['model'] or new['requirements']!=old['requirements']:
                raise ValueError('UNCHANGED_MODEL_AND_DEPENDENCIES_REQUIRED')
            body=deepcopy(old['body']);body['runtime'].update(code_root=str(new_root),data_root=str(state/'data'),enabled_roles=['ingest'])
            body['bind_host']='127.0.0.1'
            if c.read(new_config,body)!=body:raise ValueError('NEW_INGEST_CONFIGURATION_DIFFERS')
            c.save(new_config,body)
            progress('PREPARING_CONCURRENT_EXPIRY_INDEX')
            result['index']=call(new_root,new_config,NEW_SHA,'index',timeout=660,
                on_wait=lambda:progress('EXPIRY_INDEX_BUILDING'))
            progress('QUALIFYING_EXPIRY_SELECTOR_READ_ONLY')
            result['selector']=call(new_root,new_config,NEW_SHA,'profile')
            if result['selector']['seconds']>15:raise ValueError('EXPIRY_SELECTOR_STILL_TOO_SLOW')
            now=call(old_root,config,OLD_SHA,'old')
            if now['queue']!=old['queue'] or now['source']['next_ns']!=old['source']['next_ns'] or now['body']!=old['body']:
                raise ValueError('ORIGINAL_SOURCE_CHANGED_DURING_SETUP')
            queue=h.extra_attempt(old['queue'],old['source']['next_ns'])
            queue['expiry_repair_package']=NEW_SHA
            prepared_path=state/'prepared-checkpoint.local.json'
            prepared=c.read(prepared_path)
            if prepared:
                if prepared['old_queue_hash']!=c.signature(old['queue']) or prepared['source_next_ns']!=old['source']['next_ns']:
                    raise ValueError('PREPARED_SOURCE_CHECKPOINT_CHANGED')
                queue=prepared['queue']
            else:c.save(prepared_path,dict(old_queue_hash=c.signature(old['queue']),source_next_ns=old['source']['next_ns'],queue=queue))
            backup=state/'before.local.json'
            if not backup.exists():c.save(backup,old)
            call(new_root,new_config,NEW_SHA,'init',values=dict(queue=queue))
            progress('STARTING_FIXED_INGEST_ONLY')
            started=call(new_root,new_config,NEW_SHA,'start')
            began=time.monotonic();last=0;limit=timeout or body['source_budget_seconds']+180
            while True:
                observed=call(new_root,new_config,NEW_SHA,'status')
                if observed['role']['running'] and observed['role'].get('token')!=started['token']:
                    raise ValueError('FIXED_INGEST_OWNER_CHANGED')
                result.update(source_before=old['source'],source_after=observed['source'],
                    other_worker_pids_preserved=observed['others']==old['others'],
                    ingest_running=observed['role']['running'],explicit_additional_attempts=1,
                    original_config_changed=c.read(config)!=original)
                if observed['role']['running'] and int(observed['source']['next_ns'])>int(old['source']['next_ns']):
                    result.update(status='EXPIRY2_INGEST_COLLECTING',ingest_pid=observed['role']['pid']);break
                if not observed['role']['running'] and time.monotonic()-began>3:
                    matches=observed['record'].get('token')==started['token']
                    result.update(status='EXPIRY2_INGEST_STOPPED',failure_record_matches_attempt=matches,
                                  failure=dict(code=observed['record'].get('failure') if matches else 'FIXED_INGEST_EXITED_BEFORE_ROLE_RECORD'),
                                  job_after=(observed['queue'].get('jobs') or [None])[0]);break
                if time.monotonic()-began>limit:result['status']='EXPIRY2_INGEST_RUNNING_UNCONFIRMED';break
                if time.monotonic()-last>20:
                    progress('WAITING_FOR_COMMITTED_WINDOW',elapsed_seconds=round(time.monotonic()-began,1));last=time.monotonic()
                time.sleep(2)
            result['diagnostics']=h.diagnostics(state/'data/logs/ingest.log',started['recovery_id'])
            verified=call(old_root,config,OLD_SHA,'old')
            result['original_checkpoint_changed']=verified['queue']!=old['queue']
        except Exception as exc:result.update(status='EXPIRY2_INGEST_UPGRADE_NOT_COMPLETE',failure=failure(exc,h))
        c.save(report,result)
    return result


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if argv==['_control']:
        h=None
        try:
            envelope=json.load(sys.stdin);v=envelope['baseline'];h,c=load(v['helper'],v['controller'])
            result=control(envelope,h,c)
        except Exception as exc:
            result=dict(status='CONTROL_FAILED',failure=failure(exc,h))
        print(json.dumps(result,ensure_ascii=True));return int(result.get('status')=='CONTROL_FAILED')
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',required=True);p.add_argument('--helper',required=True);p.add_argument('--controller',required=True)
    p.add_argument('--apply',action='store_true');p.add_argument('--release-root');p.add_argument('--state-root');p.add_argument('--timeout-seconds',type=int)
    a=p.parse_args(argv)
    if a.timeout_seconds is not None and not 5<=a.timeout_seconds<=1200:p.error('timeout must be 5..1200 seconds')
    try:result=apply_upgrade(a.config,a.helper,a.controller,apply=a.apply,release=a.release_root,state=a.state_root,timeout=a.timeout_seconds)
    except Exception as exc:
        result=dict(status='EXPIRY2_INGEST_UPGRADE_NOT_COMPLETE',failure=failure(exc))
    print(json.dumps(result,ensure_ascii=True,indent=2))
    return 0 if result['status'] in ('EXPIRY2_INGEST_UPGRADE_PLAN','EXPIRY2_INGEST_COLLECTING','EXPIRY2_INGEST_ALREADY_RUNNING') else 2


if __name__=='__main__':raise SystemExit(main())
