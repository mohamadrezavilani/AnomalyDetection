"""Pinned web-only operator views; preserve the collector and analysis processes.

Uses the already verified controller by its bytes. No runtime configuration of
collection, cursor, source attempts, models, Tasks or legacy site is changed.
Plan by default; --apply switches only the web with journaled rollback. Optional
filter indexes are built concurrently while the existing web remains online.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import time

RELEASE='3da4822c4ad07c48b381a078cb30e32c707e0981'
WEB_SHA='4ba247ac31b70a96d58574098d30698da4987703b90198dc65f017f731227e38'
ACCEPTED=('fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20',
          'e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73')
CONTROLLER_SHA256='379e3bde722ab51e113ad78b24052ee798e50043fd7b0f28449d8a1e4994e16e'
FORMAT='USERID-OPERATOR-VIEWS-1'
SCRIPT=Path(__file__).resolve()


def public_error(exc):
    if isinstance(getattr(exc,'details',None),dict):return exc.details
    result=dict(error_type=type(exc).__name__)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):result['sqlstate']=state
    if isinstance(exc,ValueError) and re.fullmatch('[A-Z0-9_]{1,100}',str(exc)):result['code']=str(exc)
    return result


def filter_index_catalog(conn,name,predicate):
    """Only the exact nonunique, unconstrained btree may be repaired."""
    row=conn.execute("""SELECT i.indexrelid::bigint AS oid,i.indisvalid,i.indisready,i.indislive,
        i.indisunique,i.indisprimary,i.indisexclusion,i.indnatts,i.indnkeyatts,
        i.indoption::text AS options,am.amname,i.indexprs IS NULL AS plain_columns,
        i.indrelid='userid.behaviors'::regclass AS expected_table,
        pg_get_expr(i.indpred,i.indrelid) AS predicate,
        pg_get_indexdef(i.indexrelid) AS definition,
        ARRAY(SELECT pg_get_indexdef(i.indexrelid,n,true) FROM generate_series(1,3) n) AS columns,
        EXISTS(SELECT 1 FROM pg_constraint k WHERE k.conindid=i.indexrelid) AS constrained
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
        WHERE i.indexrelid=to_regclass(%s)""",('userid.'+name,)).fetchone()
    if row is None:
        if conn.execute('SELECT to_regclass(%s) AS name',('userid.'+name,)).fetchone()['name']:
            raise ValueError('FILTER_INDEX_NAME_COLLISION_REVIEW_REQUIRED')
        return None
    compact=lambda s:re.sub(r'[\s()]+','',s or '').replace('::text','')
    matches=(row['expected_table'] and row['amname']=='btree' and row['plain_columns']
        and not any(row[k] for k in ('indisunique','indisprimary','indisexclusion','constrained'))
        and row['indnatts']==row['indnkeyatts']==3 and row['options']=='0 0 0'
        and row['columns']==['source_scope','occurred_at_ns','behavior_key']
        and compact(row['definition'].split(' WHERE ',1)[0]) in {
            compact('CREATE INDEX '+name+' ON '+table+' USING btree (source_scope, occurred_at_ns, behavior_key)')
            for table in ('userid.behaviors','behaviors')}
        and compact(row['predicate'])==compact(predicate))
    if not matches:raise ValueError('FILTER_INDEX_DEFINITION_MISMATCH_REVIEW_REQUIRED')
    if not row['indislive']:raise ValueError('FILTER_INDEX_NOT_LIVE_REVIEW_REQUIRED')
    return dict(oid=row['oid'],ready=row['indisready'],valid=row['indisvalid'])


def prepare_filter_indexes(cfg,*,apply=True,budget_seconds=1500):
    """Concurrent DDL waits for writers/snapshots without a 1s lock timeout.

    Every DDL statement is bounded by both ten minutes and the remaining whole
    setup budget. Settings belong only to this short-lived connection. Repair
    an exact invalid index with REINDEX INDEX CONCURRENTLY; never drop evidence,
    valid indexes or unrelated definitions, and never stop a database backend.
    """
    from userid_product.storage import Database
    from userid_product.storage.database import lock_key
    from userid_product.web.indexes import FILTER_INDEXES
    db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
                read_only=not apply,statement_ms=60000,lock_ms=0)
    began=time.monotonic();deadline=began+budget_seconds;results={};mutated=False
    try:
        conn=db.conn
        if apply and not conn.execute('SELECT pg_try_advisory_lock(%s) AS acquired',
                (lock_key('userid:web-filter-index-setup'),)).fetchone()['acquired']:
            raise ValueError('FILTER_INDEX_SETUP_ALREADY_RUNNING')
        active=conn.execute("SELECT 1 FROM pg_stat_progress_create_index WHERE relid='userid.behaviors'::regclass AND pid<>pg_backend_pid() LIMIT 1").fetchone()
        if active:raise ValueError('FILTER_INDEX_BUILD_ALREADY_ACTIVE')
        for name,predicate in FILTER_INDEXES.items():
            start=time.monotonic();before=filter_index_catalog(conn,name,predicate)
            if before and before['ready'] and before['valid']:
                results[name]=dict(status='READY',operation='UNCHANGED',before=before);continue
            action='REINDEX_CONCURRENTLY' if before else 'CREATE_CONCURRENTLY'
            if not apply:
                results[name]=dict(status='PLANNED',operation=action,before=before);continue
            remaining=int((deadline-time.monotonic())*1000)
            if remaining<100:raise ValueError('FILTER_INDEX_SETUP_DEADLINE')
            conn.execute("SELECT set_config('statement_timeout',%s,false)",(str(min(600000,remaining)),))
            # A concurrent build may spend minutes legitimately waiting for
            # old transactions. Its full statement deadline bounds this wait.
            conn.execute("SET lock_timeout='0'")
            mutated=True
            if before:conn.execute('REINDEX INDEX CONCURRENTLY userid.'+name)
            else:conn.execute('CREATE INDEX CONCURRENTLY '+name+' ON userid.behaviors(source_scope,occurred_at_ns,behavior_key) WHERE '+predicate)
            after=filter_index_catalog(conn,name,predicate)
            if not after or not after['valid'] or not after['ready']:raise ValueError('FILTER_INDEX_NOT_READY')
            results[name]=dict(status='READY',operation=action,before=before,after=after,
                               seconds=round(time.monotonic()-start,3))
        return dict(status='BEHAVIOR_FILTER_INDEXES_READY' if all(r['status']=='READY' for r in results.values()) else 'BEHAVIOR_FILTER_INDEXES_PLANNED',
                    indexes=results,concurrently=True,database_mutated=mutated,workers_changed=False,
                    ddl_lock_timeout_ms=0,ddl_statement_max_seconds=600,setup_budget_seconds=budget_seconds,
                    seconds=round(time.monotonic()-began,3))
    finally:db.close()


def refresh_prepared_journal(c,body,current_config,release,state):
    """A failed pre-switch attempt must not pin yesterday's worker PIDs."""
    code,_,new_code,state=c.paths(body,release,state)
    if not state.exists():return False
    path=state/'private/Web_Switch.local.json'
    with c.file_lock(state/'install.lock'):
        journal=c.read(path)
        if not journal or journal.get('phase')!='PREPARED':return False
        if (journal.get('format')!=FORMAT or journal.get('release')!=RELEASE or
            journal.get('current_config')!=str(Path(current_config).resolve()) or
            journal.get('new_code')!=str(new_code) or journal.get('original_config')!=body):
            raise ValueError('WEB_SWITCH_JOURNAL_MISMATCH')
        fresh=c.rpc(code,current_config,c.OLD_SHA,'inspect')
        baseline(fresh)
        if int(fresh['source']['next_ns'])<int(journal['baseline']['source']['next_ns']):
            raise ValueError('SOURCE_CURSOR_MOVED_BACKWARDS')
        c.save(state/'private/Web_Switch_Previous.local.json',journal)
        journal['baseline']=fresh;c.save(path,journal)
        return True


def staged_read_check(cfg):
    from userid_product.web import create_app
    from userid_product.web.config import WebConfig
    private=cfg.secrets()
    if private.get('web_auth') is not None:raise ValueError('VIEWER_LOGIN_STILL_CONFIGURED')
    app=create_app(WebConfig(cfg.runtime['database_name'],cfg.instance,cfg.scope,reviewer=cfg.body['reviewer']),
                   private['database'],secret_key=private['web_secret'])
    result={}
    for path in ('/','/users','/cases?view=services','/cases?view=users','/cases?view=all','/signals','/readiness'):
        times=[]
        for attempt in range(2):
            began=time.monotonic();response=app.test_client().get(path);times.append(round(time.monotonic()-began,4))
            if response.status_code==200:break
            if response.status_code!=503:break
        body=response.get_data(as_text=True)
        code=next((x for x in ('READ_TIMEOUT','READ_MODEL_REBUILD_REQUIRED','RESPONSE_BUDGET','INTERNAL_ERROR') if x in body),None)
        result[path]=dict(http_status=response.status_code,seconds=times[-1],attempt_seconds=times,error_code=code)
        if response.status_code!=200:
            exc=ValueError('STAGED_WEB_READ_FAILED')
            exc.details=dict(code='STAGED_WEB_READ_FAILED',path=path,pages=result,web_switch_attempted=False)
            raise exc
    return result


def preserve_processing(before,after):
    for role in ('ingest','analysis'):
        a,b=before[role],after[role]
        if a.get('running'):
            if not b.get('running') or any(a.get(k)!=b.get(k) for k in ('pid','token','created_at','instance_id')):
                raise ValueError('PROCESSING_OWNER_CHANGED')
        elif b.get('running'):
            raise ValueError('PROCESSING_CHANGED_EXTERNALLY')


def baseline(info):
    if set(info['config']['runtime']['enabled_roles'])!={'ingest','analysis','web'} or info['config']['legacy'] is not None:
        raise ValueError('INDEPENDENT_PILOT_REQUIRED')
    if any(info['roles'][r]['running'] for r in ('history','supervisor')):
        raise ValueError('ACTIVE_SUPERVISOR_OR_HISTORY_REQUIRES_SCOPED_PLAN')
    if set(info['desired'].get('roles',[]))!={'ingest','analysis','web'}:
        raise ValueError('COLLECTOR_DESIRED_STATE_CHANGED')


def load_controller(path=None):
    default=SCRIPT.with_name('Install_UserID_Viewer.py')
    if not default.is_file(): default=SCRIPT.with_name('install_userid_viewer.py')
    path=Path(path or os.environ.get('P24_USERID_VIEWS_CONTROLLER') or default).resolve()
    if hashlib.sha256(path.read_bytes()).hexdigest()!=CONTROLLER_SHA256:
        raise ValueError('PINNED_WEB_CONTROLLER_REQUIRED')
    spec=importlib.util.spec_from_file_location('userid_views_controller',path)
    c=importlib.util.module_from_spec(spec);spec.loader.exec_module(c)
    c.SCRIPT=SCRIPT;c.RELEASE=RELEASE;c.WEB_SHA=WEB_SHA;c.FORMAT=FORMAT
    c.require_processing=preserve_processing;c.validate_baseline=baseline
    original_verify=c.verify_pages
    def verify(config,*,familiar):
        result=original_verify(config,familiar=familiar)
        if familiar:
            for view in ('services','users','all'):
                path='/cases?view='+view
                body=c.http(config,path)
                if 'aria-label="نماهای آنومالی"'.encode() not in body:
                    raise ValueError('OPERATOR_VIEWS_NOT_VERIFIED')
                result[path]=200
        return result
    c.verify_pages=verify
    original_progress=c.progress
    def progress(phase,**values):
        phase={'PREPARING_CONCURRENT_IP_INDEX':'PREPARING_BEHAVIOR_FILTER_INDEXES',
               'CONCURRENT_IP_INDEX_RUNNING':'BEHAVIOR_FILTER_INDEXES_BUILDING',
               'FAMILIAR_WEB_ONLINE':'OPERATOR_VIEWS_ONLINE'}.get(phase,phase)
        original_progress(phase,**values)
    c.progress=progress
    return c,path


def control(envelope,c):
    root=Path(envelope['root']).resolve();sys.path.insert(0,str(root));os.chdir(root)
    if envelope['action']=='views-package':
        info=c.package_info(root)
        if info['package']['source_sha256'] not in ACCEPTED:raise ValueError('ACCEPTED_COLLECTOR_REQUIRED')
        return info
    if envelope['sha'] not in (*ACCEPTED,WEB_SHA):raise ValueError('PINNED_RUNTIME_REQUIRED')
    c.OLD_SHA=envelope['sha']
    if envelope['action']=='index':
        if envelope['sha']!=WEB_SHA:raise ValueError('PINNED_VIEWS_REQUIRED')
        info=c.package_info(root)
        if info['package']['source_sha256']!=WEB_SHA:raise ValueError('PINNED_RUNTIME_REQUIRED')
        from userid_product.runtime.config import Settings
        cfg=Settings.load(envelope['config'])
        if cfg.runtime['enabled_roles']!=['web'] or cfg.body['legacy'] is not None:
            raise ValueError('WEB_ONLY_CONFIGURATION_REQUIRED')
        return prepare_filter_indexes(cfg)
    if envelope['action']=='profile-web':
        if envelope['sha']!=WEB_SHA:raise ValueError('PINNED_VIEWS_REQUIRED')
        if c.package_info(root)['package']['source_sha256']!=WEB_SHA:raise ValueError('PINNED_RUNTIME_REQUIRED')
        from userid_product.runtime.config import Settings
        from tools.inspect_userid_web import inspect
        cfg=Settings.load(envelope['config'])
        result=inspect(cfg,envelope['baseline']['date'],'ab0a394d')
        from tools.inspect_userid_cases import inspect as inspect_cases
        result['cases']=inspect_cases(cfg)
        return result
    if envelope['action']=='init-web':
        result=c.control(envelope)
        from userid_product.runtime.config import Settings
        result['preflight_pages']=staged_read_check(Settings.load(envelope['config']))
        return result
    return c.control(envelope)


def install(current_config,*,controller=None,release=None,state=None,apply=False,rollback=False,observe_seconds=45,profile_date=None):
    c,path=load_controller(controller)
    body=c.read(current_config)
    code=Path(body['runtime']['code_root']).resolve()
    # Separate interpreter: never combine two immutable runtime packages.
    old_env=os.environ.get('P24_USERID_VIEWS_CONTROLLER');os.environ['P24_USERID_VIEWS_CONTROLLER']=str(path)
    try:
        info=c.rpc(code,None,'DISCOVER_ACCEPTED_PACKAGE','views-package')
        c.OLD_SHA=info['package']['source_sha256']
        refreshed=refresh_prepared_journal(c,body,current_config,release,state) if apply and not rollback else False
        result=c.install(current_config,release=release,state=state,apply=apply,rollback=rollback,observe_seconds=observe_seconds)
        result.update(format=FORMAT,collection_configuration_changed=False,model_changed=False,
                      source_attempts_reset=False,checkpoint_rewritten_by_controller=False,setup_baseline_refreshed=refreshed)
        if 'ip_index' in result:result['filter_indexes']=result.pop('ip_index')
        if result.get('processing'):
            result['processing_all_running']=all(r['running'] for r in result['processing'].values())
        if result.get('status')=='USERID_FAMILIAR_WEB_ONLINE':result['status']='USERID_OPERATOR_VIEWS_ONLINE'
        if profile_date and result.get('status')=='USERID_OPERATOR_VIEWS_ONLINE':
            c.progress('MEASURING_INSTALLED_WEB_FILTERS',date=profile_date)
            try:
                profile=c.rpc(result['release_root'],result['web_config'],WEB_SHA,'profile-web',
                              baseline=dict(date=profile_date),timeout=300)
                profile_path=Path(result['report']).with_name('Web_Profile_After.json');c.save(profile_path,profile)
                result['web_profile_report']=str(profile_path)
                result['web_profile_after']=dict(date=profile['date'],runtime_build=profile['runtime_build'],
                    unknown_definition=profile['unknown_definition'],coverage=profile['coverage'],
                    all_pages_read_ok=all(p['status']=='READ_OK' for p in profile['pages'].values()),
                    pages={k:{field:v[field] for field in ('status','seconds','failure','reference_count') if field in v}
                           for k,v in profile['pages'].items()})
                if 'cases' in profile:
                    result['web_profile_after']['cases']={view:{k:v[k] for k in ('http_status','seconds','error_code','phases') if k in v}
                                                          for view,v in profile['cases']['pages'].items()}
                    result['web_profile_after']['all_pages_read_ok'] &= all(v['http_status']==200 for v in profile['cases']['pages'].values())
            except Exception as exc:result['web_profile_after']=dict(status='UNMEASURED',failure=public_error(exc))
        if result.get('report'):c.save(result['report'],result)
        return result
    finally:
        if old_env is None:os.environ.pop('P24_USERID_VIEWS_CONTROLLER',None)
        else:os.environ['P24_USERID_VIEWS_CONTROLLER']=old_env


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if argv==['_control']:
        try:
            c,_=load_controller();result=control(json.load(sys.stdin),c)
        except BaseException as exc:
            # Never include arbitrary exception text, configuration or SQL.
            result=dict(status='CONTROL_FAILED',failure=public_error(exc))
        print(json.dumps(result,ensure_ascii=True));return int(result.get('status')=='CONTROL_FAILED')
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--current-config',required=True);p.add_argument('--web-controller')
    p.add_argument('--release-root');p.add_argument('--state-root');p.add_argument('--observe-seconds',type=int,default=45)
    p.add_argument('--apply',action='store_true');p.add_argument('--rollback',action='store_true')
    p.add_argument('--profile-date')
    a=p.parse_args(argv)
    if not 0<=a.observe_seconds<=300:p.error('observe seconds must be 0..300')
    if a.profile_date:
        from datetime import date
        try:
            if date.fromisoformat(a.profile_date).isoformat()!=a.profile_date:raise ValueError()
        except ValueError:p.error('profile date must be YYYY-MM-DD')
    try:result=install(a.current_config,controller=a.web_controller,release=a.release_root,state=a.state_root,
                       apply=a.apply,rollback=a.rollback,observe_seconds=a.observe_seconds,profile_date=a.profile_date)
    except BaseException as exc:
        result=dict(status='USERID_VIEWS_UPGRADE_FAILED',failure=public_error(exc))
    print(json.dumps(result,ensure_ascii=True,indent=2))
    return 0 if result.get('status') in ('USERID_WEB_INSTALL_PLAN','USERID_OPERATOR_VIEWS_ONLINE','USERID_PREVIOUS_WEB_RESTORED') else 1


if __name__=='__main__':raise SystemExit(main())
