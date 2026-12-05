"""Pinned pilot-only expiry repair and familiar UI; no legacy-site cutover.

Plan by default. Before stopping anything, qualify the new SQL in a read-only
session. Preserve the existing database, data directory, secrets and source
attempts. A private journal backs up configuration/ownership and resumes a
controller interruption. Only the UserID pilot roles are restarted.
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

RELEASE='c8f1fc08e0cd251ee75a5bb62a2ff1f9e373dfb9'
OLD_SHA='fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20'
NEW_SHA='e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73'
CONTROLLER_SHA256='2be3d030379d9d50e6e2b2ca246ba4cfaaef95dfabbfc51ff3e4bf4e33c39ebb'
ROLES=('web','analysis','ingest')
FORMAT='USERID-PILOT-EXPIRY-UPGRADE-1'
SCRIPT=Path(__file__).resolve()


def load_controller(path):
    path=Path(path).resolve()
    if hashlib.sha256(path.read_bytes()).hexdigest()!=CONTROLLER_SHA256:
        raise ValueError('PINNED_WEB_CONTROLLER_REQUIRED')
    spec=importlib.util.spec_from_file_location('userid_upgrade_control',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    module.SCRIPT=SCRIPT
    return module


def call(c,root,config,sha,action,values=None,**kwargs):
    return c.rpc(root,config,sha,action,baseline=dict(controller=str(Path(c.__file__).resolve()),args=values or {}),**kwargs)


def public_error(exc):
    if hasattr(exc,'details'):return exc.details
    result=dict(error_type=type(exc).__name__)
    if isinstance(exc,ValueError) and re.fullmatch('[A-Z0-9_]{1,100}',str(exc)):result['code']=str(exc)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):result['sqlstate']=state
    return result


def progress(phase,**values):
    print(json.dumps(dict(status='USERID_PILOT_UPGRADE_PROGRESS',phase=phase,**values)),flush=True)


def read_qualification(cfg):
    from userid_product.storage import Database
    from userid_product.storage.repository import EXPIRY_SEAL_READ,EXPIRY_REMAINING
    db=Database(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,
                read_only=True,statement_ms=20000,lock_ms=150)
    try:
        before=db.conn.execute('SELECT next_ns,publication_epoch FROM userid.sources WHERE source_scope=%s',(cfg.scope,)).fetchone()
        if not before:raise ValueError('EXISTING_SOURCE_REQUIRED')
        serialized=int(db.conn.execute('SHOW server_version_num').fetchone()['server_version_num'])>=180000
        options='ANALYZE TRUE,FORMAT JSON'+(',SERIALIZE TEXT' if serialized else '')
        results={}
        for name,query,params in (
            ('seal_complete',EXPIRY_SEAL_READ,(cfg.scope,before['next_ns']+300_000_000_000,60000,cfg.scope)),
            ('remaining_due',EXPIRY_REMAINING,(cfg.scope,before['next_ns']+300_000_000_000,60000))):
            began=time.monotonic()
            raw=db.conn.execute('EXPLAIN ('+options+') '+query,params).fetchone()['QUERY PLAN'][0]
            labels=[]
            def visit(node):
                if node.get('Relation Name') in ('requests','behaviors'):
                    label={k:node[k] for k in ('Node Type','Relation Name','Index Name','Actual Rows','Actual Loops') if k in node}
                    label['visited_rows']=(node.get('Actual Rows',0)+node.get('Rows Removed by Filter',0))*node.get('Actual Loops',0)
                    labels.append(label)
                for child in node.get('Plans',[]):visit(child)
            visit(raw['Plan'])
            results[name]=dict(seconds=time.monotonic()-began,rows=raw['Plan']['Actual Rows'],scans=labels[:40])
        no_scan=all(not any(s['Node Type']=='Seq Scan' and s['visited_rows']>10000 for s in r['scans']) for r in results.values())
        # Exercise the actual page readers before taking down the current web.
        # Flask's in-process GET client opens no listener and writes no feedback.
        from userid_product.web import create_app
        from userid_product.web.config import WebConfig
        private=cfg.secrets()
        app=create_app(WebConfig(cfg.runtime['database_name'],cfg.instance,cfg.scope,reviewer=cfg.body['reviewer']),
                       private['database'],secret_key=private['web_secret'])
        pages={}
        with app.test_client() as client:
            for path in ('/','/users','/cases','/signals','/readiness'):
                began=time.monotonic();response=client.get(path)
                pages[path]=dict(status=response.status_code,seconds=time.monotonic()-began)
        after=db.conn.execute('SELECT next_ns,publication_epoch FROM userid.sources WHERE source_scope=%s',(cfg.scope,)).fetchone()
        return dict(qualified=before==after and no_scan and all(r['seconds']<=15 for r in results.values()) and all(v['status']==200 for v in pages.values()),
                    queries=results,pages=pages,pages_ready=all(v['status']==200 for v in pages.values()),source_unchanged=before==after,read_only=True,
                    postgresql_serialization_measured=serialized,source_attempt_consumed=False,
                    full_ingestion_qualified=False)
    finally:db.close()


def control(envelope,c):
    root=Path(envelope['root']).resolve();sys.path.insert(0,str(root));os.chdir(root)
    if envelope['sha'] not in (OLD_SHA,NEW_SHA):raise ValueError('UPGRADE_RUNTIME_PIN_REQUIRED')
    info=c.package_info(root)
    if info['package']['source_sha256']!=envelope['sha']:raise ValueError('PINNED_RUNTIME_REQUIRED')
    action=envelope['action'];values=envelope['baseline']['args']
    if action=='package':return info
    from userid_product.runtime import files,processes,operations
    files.read=processes.read=operations.read=c.read
    from userid_product.runtime.config import Settings
    cfg=Settings.load(envelope['config'])
    if set(cfg.runtime['enabled_roles'])!=set(ROLES) or cfg.body['legacy'] is not None:
        raise ValueError('PILOT_ONLY_CONFIGURATION_REQUIRED')
    rows=c.process_rows();roles={r:c.role_status(cfg,r,rows) for r in processes.ROLES}
    expected=operations.owner(cfg,info['package']);actual=c.read(cfg.data/'owner.json')
    if action=='qualify-expiry':
        if envelope['sha']!=NEW_SHA:raise ValueError('FIXED_EXPIRY_PACKAGE_REQUIRED')
        return read_qualification(cfg)
    if action=='upgrade-status':
        return dict(**info,config=cfg.body,roles=roles,owner=actual,prepared=actual==expected,
                    desired=c.read(cfg.data/'desired.json',{}),source=c.snapshot(cfg))
    if any(roles[r]['running'] for r in ('supervisor','history')):raise ValueError('UNEXPECTED_CONTROLLER_RUNNING')
    if action=='stopped-source':
        if roles['ingest']['running']:raise ValueError('STOPPED_INGEST_REQUIRED')
        with c.file_lock(cfg.data/'control.lock'):
            record,checkpoint=c.stopped_ingest(cfg)
        return dict(record=record,checkpoint=checkpoint)
    if action=='upgrade-ip-index':
        if envelope['sha']!=NEW_SHA or actual!=expected:raise ValueError('FIXED_PILOT_OWNER_REQUIRED')
        from userid_product.web.indexes import prepare
        return prepare(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,apply=True)
    if action=='upgrade-stop':
        if actual!=expected and any(roles[r]['running'] for r in ROLES):raise ValueError('PILOT_OWNER_MISMATCH')
        baseline=values.get('roles')
        if baseline:
            for r in ROLES:
                if roles[r]['running'] and not c.same_process(baseline[r],roles[r]):raise ValueError('PILOT_ROLE_OWNER_CHANGED')
        with c.file_lock(cfg.data/'control.lock'):
            desired=c.read(cfg.data/'desired.json',{})
            if set(desired.get('roles',[]))-set(ROLES):raise ValueError('PILOT_DESIRED_STATE_CHANGED')
            if values.get('desired') is not None and desired not in (values['desired'],dict(values['desired'],roles=[])):
                raise ValueError('PILOT_DESIRED_STATE_CHANGED')
            c.save(cfg.data/'desired.json',dict(desired,roles=[]))
            for r in ROLES:
                if roles[r]['running']:c.save(cfg.data/'state'/(r+'.stop.json'),dict(token=roles[r]['token']))
        until=time.monotonic()+45
        while time.monotonic()<until:
            current=c.process_rows()
            if not any(c.role_status(cfg,r,current)['running'] for r in ROLES):return dict(status='PILOT_ROLES_STOPPED')
            time.sleep(.2)
        raise ValueError('PILOT_STOP_PENDING_NO_PID_KILL')
    if action=='upgrade-owner':
        if envelope['sha']!=NEW_SHA:raise ValueError('FIXED_EXPIRY_PACKAGE_REQUIRED')
        with c.file_lock(cfg.data/'control.lock'):
            actual=c.read(cfg.data/'owner.json');desired=c.read(cfg.data/'desired.json',{})
            if actual not in (values['original_owner'],expected):raise ValueError('PILOT_OWNER_CHANGED_EXTERNALLY')
            if desired not in (values['original_desired'],dict(values['original_desired'],roles=[])):
                raise ValueError('PILOT_DESIRED_STATE_CHANGED')
            if actual!=expected and any(roles[r]['running'] for r in ROLES):raise ValueError('PILOT_ROLES_MUST_STOP_BEFORE_OWNER_CHANGE')
            if actual!=expected:c.save(cfg.data/'owner.json',expected)
            if desired!=values['original_desired']:c.save(cfg.data/'desired.json',values['original_desired'])
        return dict(status='PILOT_OWNER_READY')
    if action=='upgrade-start':
        if actual!=expected:raise ValueError('PILOT_OWNER_MISMATCH')
        role=values['role']
        if role not in ROLES:raise ValueError('PILOT_ROLE_REQUIRED')
        desired=c.read(cfg.data/'desired.json',{})
        if role not in desired.get('roles',[]):raise ValueError('PILOT_ROLE_NOT_DESIRED')
        if roles[role]['running']:return roles[role]
        if role=='web':return c.launch_web(cfg)
        if role=='ingest':
            record,queue=c.stopped_ingest(cfg)
            jobs=queue.get('jobs') or []
            if jobs:
                job=jobs[0];frontier=int(c.snapshot(cfg)['next_ns'])
                recovered=job.get('fresh') is True and int(job['start_ns'])<frontier
                if type(job.get('attempts')) is not int or job['attempts']>=3 and not recovered:
                    raise ValueError('SOURCE_ATTEMPT_BUDGET_NOT_RESET')
        token=uuid.uuid4().hex;child=c.detach_role(cfg,role,token)
        began=time.monotonic()
        while time.monotonic()-began<15:
            current=c.role_status(cfg,role)
            if current['running'] and current.get('token')==token and time.monotonic()-began>=2:return current
            if child.poll() is not None and child.returncode!=0:break
            time.sleep(.2)
        raise ValueError('PILOT_ROLE_START_NOT_CONFIRMED')
    raise ValueError('PILOT_CONTROL_ACTION_INVALID')


def restored_old(c,config,journal):
    current=c.read(config)
    if current==journal['new_config']:
        call(c,journal['new_root'],config,NEW_SHA,'upgrade-stop')
    elif current!=journal['original_config']:raise ValueError('PILOT_CONFIGURATION_CHANGED_EXTERNALLY')
    data=Path(journal['original_config']['runtime']['data_root'])
    with c.file_lock(data/'control.lock'):
        c.save(config,journal['original_config']);c.save(data/'owner.json',journal['original_owner'])
        c.save(data/'desired.json',journal['original_desired'])
    roles={}
    for r in ('web','analysis'):roles[r]=call(c,journal['old_root'],config,OLD_SHA,'upgrade-start',dict(role=r))
    c.verify_pages(journal['original_config'],familiar=False)
    journal['phase']='ROLLED_BACK';journal['old_roles'].update(roles)
    return roles


def upgrade(config,controller,*,release_root=None,state_root=None,apply=False,rollback=False,observe_seconds=30):
    c=load_controller(controller);config=Path(config).resolve();body=c.read(config)
    if not isinstance(body,dict):raise ValueError('CURRENT_CONFIGURATION_REQUIRED')
    data=Path(body['runtime']['data_root']).resolve()
    state=Path(state_root).resolve() if state_root else data.parent/'upgrade-expiry1'
    target=Path(release_root).resolve() if release_root else Path(body['runtime']['code_root']).resolve().parent/('userid-product-'+RELEASE[:7])
    code=Path(body['runtime']['code_root']).resolve()
    if any(a==b or a.is_relative_to(b) or b.is_relative_to(a) for a,b in ((target,data),(state,data),(state,target),(state,code))):
        raise ValueError('UPGRADE_PATHS_OVERLAP')
    if not apply:return dict(status='USERID_PILOT_UPGRADE_PLAN',release_commit=RELEASE,new_root=str(target),
        source_attempt_consumed=False,workers_changed=False,database_mutated=False)
    state.mkdir(parents=True,exist_ok=True)
    private=state/'private';private.mkdir(exist_ok=True,mode=0o700)
    journal_path=private/'Upgrade.local.json';report_path=state/'Upgrade_Result.json'
    with c.file_lock(state/'upgrade.lock'):
        journal=c.read(journal_path)
        result=dict(status='USERID_PILOT_UPGRADE_NOT_COMPLETE',release_commit=RELEASE,report=str(report_path),
            tasks_changed=False,legacy_site_cutover=False,data_reset=False,checkpoint_rewritten_by_controller=False,
            source_attempts_reset=False,private_contents_printed=False,operational_acceptance=False)
        switched=False;web_online=False
        try:
            if journal and (journal.get('format')!=FORMAT or journal.get('release')!=RELEASE or
                journal.get('current_config')!=str(config) or journal.get('new_root')!=str(target)):
                raise ValueError('UPGRADE_JOURNAL_MISMATCH')
            if journal and body not in (journal['original_config'],journal['new_config']):raise ValueError('PILOT_CONFIGURATION_CHANGED_EXTERNALLY')
            progress('CHECKOUT_PINNED_EXPIRY_REPAIR')
            c.RELEASE=RELEASE;c.stage(target)
            package=call(c,target,None,NEW_SHA,'package')
            if not journal:
                old_root=Path(body['runtime']['code_root']).resolve()
                old=call(c,old_root,config,OLD_SHA,'upgrade-status')
                if not old['prepared']:raise ValueError('PILOT_OWNER_MISMATCH')
                if set(old['desired'].get('roles',[]))!=set(ROLES):raise ValueError('PILOT_DESIRED_STATE_CHANGED')
                if old['roles']['ingest']['running'] or any(old['roles'][r]['running'] for r in ('supervisor','history')):
                    raise ValueError('KNOWN_PAUSED_SOURCE_REQUIRED')
                # Recovery must also work when either old serving role has
                # exited. Ownership and the paused source are checked below;
                # the new page readers are qualified before any switch.
                if old['roles']['web']['running']:c.verify_pages(body,familiar=False)
                stopped=call(c,old_root,config,OLD_SHA,'stopped-source')
                job=c.recovery_job(stopped['record'],stopped['checkpoint'],old['config']['runtime']['instance_id'])
                if not job['fresh'] or job['start_ns']!=old['source']['next_ns']:raise ValueError('FRESH_BLOCKED_INGEST_REQUIRED')
                if package['model']!=old['model'] or package['requirements']!=old['requirements']:
                    raise ValueError('UNCHANGED_MODEL_AND_DEPENDENCIES_REQUIRED')
                new=deepcopy(body);new['runtime']['code_root']=str(target)
                trial=private/'Trial.local.json';c.save(trial,new)
                progress('QUALIFY_NEW_SQL_WITHOUT_SOURCE_ATTEMPT')
                measured=call(c,target,trial,NEW_SHA,'qualify-expiry',timeout=50)
                result['read_qualification']=measured
                if not measured['qualified']:raise ValueError('NEW_EXPIRY_READ_QUALIFICATION_FAILED')
                journal=dict(format=FORMAT,release=RELEASE,current_config=str(config),new_root=str(target),old_root=str(old_root),
                    original_config=body,new_config=new,original_owner=old['owner'],original_desired=old['desired'],
                    old_roles=old['roles'],initial_source=old['source'],initial_job=job,
                    initial_checkpoint=stopped['checkpoint'],legacy_health=c.legacy_health(),phase='QUALIFIED')
                c.save(journal_path,journal)
            result['initial_source']=journal['initial_source'];result['initial_job']=journal['initial_job']
            result['new_root']=str(target);result['model_version']=package['model'];result['runtime']=package['package']
            if rollback:
                restored_old(c,config,journal);c.save(journal_path,journal)
                result.update(status='USERID_PREVIOUS_PILOT_RESTORED',ingest_left_paused=True)
            else:
                prior_phase=journal['phase'];prior_roles=journal.get('new_roles',{})
                current=c.read(config)
                if current==journal['original_config']:
                    progress('STOPPING_USERID_PILOT_ONLY')
                    call(c,journal['old_root'],config,OLD_SHA,'upgrade-stop',dict(roles=journal['old_roles'],desired=journal['original_desired']),timeout=55)
                    journal['phase']='OLD_ROLES_STOPPED';c.save(journal_path,journal);switched=True
                    c.save(config,journal['new_config']);journal['phase']='CURRENT_CONFIG_UPDATED';c.save(journal_path,journal)
                    progress('CURRENT_CONFIG_UPDATED')
                else:switched=True
                call(c,target,config,NEW_SHA,'upgrade-owner',dict(original_owner=journal['original_owner'],original_desired=journal['original_desired']))
                journal['phase']='NEW_OWNER_READY';c.save(journal_path,journal)
                web=call(c,target,config,NEW_SHA,'upgrade-start',dict(role='web'))
                c.verify_pages(journal['new_config'],familiar=True);web_online=True
                journal['phase']='WEB_ONLINE';c.save(journal_path,journal)
                progress('FAMILIAR_SITE_ONLINE',url='http://127.0.0.1:5022/',web_pid=web['pid'])
                analysis=call(c,target,config,NEW_SHA,'upgrade-start',dict(role='analysis'))
                launch_before=call(c,target,config,NEW_SHA,'upgrade-status')
                if int(launch_before['source']['next_ns'])<int(journal['initial_source']['next_ns']):raise ValueError('SOURCE_CURSOR_MOVED_BACKWARDS')
                continued=(prior_phase in ('ONLINE','SOURCE_CONFIRMED') and 'ingest' in prior_roles
                    and c.same_process(prior_roles['ingest'],launch_before['roles']['ingest']))
                ingest=call(c,target,config,NEW_SHA,'upgrade-start',dict(role='ingest'))
                started=dict(web=web,analysis=analysis,ingest=ingest)
                journal['new_roles']=started;c.save(journal_path,journal)
                def check_roles(observed):
                    if not all(c.same_process(started[r],observed['roles'][r]) for r in ROLES):
                        raise ValueError('UPGRADED_PILOT_ROLE_STOPPED_OR_CHANGED')
                # If already caught up, allow the next five-minute window to
                # become available as well as one normal bounded source read.
                until=time.monotonic()+300+body['source_budget_seconds']+120
                while True:
                    observed=call(c,target,config,NEW_SHA,'upgrade-status')
                    if not observed['roles']['ingest']['running']:
                        stopped=call(c,target,config,NEW_SHA,'stopped-source')
                        code=stopped['record'].get('failure')
                        raise ValueError(code if isinstance(code,str) and re.fullmatch('[A-Z0-9_]{1,100}',code) else 'UPGRADED_INGEST_STOPPED')
                    check_roles(observed)
                    if (continued and int(observed['source']['next_ns'])>int(journal['initial_source']['next_ns']) or
                        int(observed['source']['next_ns'])>int(launch_before['source']['next_ns'])):break
                    if time.monotonic()>=until:raise ValueError('UPGRADED_PUBLICATION_NOT_CONFIRMED')
                    progress('WAITING_FOR_FIXED_WINDOW_PUBLICATION',next_ns=observed['source']['next_ns'])
                    time.sleep(5)
                progress('FIXED_WINDOW_PUBLISHED',next_ns=observed['source']['next_ns'])
                journal['phase']='SOURCE_CONFIRMED';c.save(journal_path,journal)
                progress('PREPARING_IP_SEARCH_WHILE_COLLECTING')
                def index_wait():
                    check_roles(call(c,target,config,NEW_SHA,'upgrade-status'))
                    progress('IP_SEARCH_INDEX_RUNNING_SITE_ONLINE')
                result['ip_search']=call(c,target,config,NEW_SHA,'upgrade-ip-index',timeout=1830,on_wait=index_wait)
                until=time.monotonic()+observe_seconds
                while time.monotonic()<until:
                    observed=call(c,target,config,NEW_SHA,'upgrade-status')
                    check_roles(observed)
                    time.sleep(min(3,max(0,until-time.monotonic())))
                c.verify_pages(journal['new_config'],familiar=True)
                result.update(status='USERID_PILOT_UPGRADED_AND_COLLECTING',source_after=observed['source'],
                    source_advanced=int(observed['source']['next_ns'])>int(journal['initial_source']['next_ns']),current_config_changed=True,login_unchanged=True,local_url='http://127.0.0.1:5022/',
                    publication_observed_this_run=int(observed['source']['next_ns'])>int(launch_before['source']['next_ns']),
                    roles={r:dict(pid=observed['roles'][r]['pid'],running=observed['roles'][r]['running']) for r in ROLES},
                    auto_stop_at_deadline=False)
                journal['phase']='ONLINE';c.save(journal_path,journal)
            legacy=c.legacy_health()
            if journal['legacy_health'].get('status')=='ok' and legacy!=journal['legacy_health']:raise ValueError('LEGACY_HEALTH_CHANGED')
            result.update(legacy_site_preserved=True,legacy_health=legacy)
        except Exception as exc:
            result['status']='USERID_PILOT_UPGRADE_NOT_COMPLETE';result['failure']=public_error(exc)
            if switched and not web_online:
                try:
                    restored_old(c,config,journal);c.save(journal_path,journal)
                    result.update(previous_pilot_web_restored=True,ingest_left_paused=True)
                except Exception as restore:result['restore_failure']=public_error(restore)
            if web_online:result.update(familiar_web_left_online=True,local_url='http://127.0.0.1:5022/')
        c.save(report_path,result)
        return result


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if argv==['_control']:
        try:
            envelope=json.load(sys.stdin);c=load_controller(envelope['baseline']['controller'])
            result=control(envelope,c);code=0
        except BaseException as exc:result=dict(status='CONTROL_FAILED',failure=public_error(exc));code=2
        print(json.dumps(result,ensure_ascii=True),flush=True);return code
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--current-config',required=True)
    parser.add_argument('--web-controller',default=str(SCRIPT.parent/'Install_UserID_Web.py'))
    parser.add_argument('--release-root');parser.add_argument('--state-root')
    parser.add_argument('--apply',action='store_true');parser.add_argument('--rollback',action='store_true')
    parser.add_argument('--observe-seconds',type=int,default=30)
    args=parser.parse_args(argv)
    try:
        if not 0<=args.observe_seconds<=600:raise ValueError('OBSERVATION_RANGE_INVALID')
        result=upgrade(args.current_config,args.web_controller,release_root=args.release_root,state_root=args.state_root,
            apply=args.apply,rollback=args.rollback,observe_seconds=args.observe_seconds)
    except Exception as exc:result=dict(status='USERID_PILOT_UPGRADE_NOT_COMPLETE',failure=public_error(exc))
    print(json.dumps(result,ensure_ascii=True,indent=2),flush=True)
    return 2 if result['status']=='USERID_PILOT_UPGRADE_NOT_COMPLETE' else 0


if __name__=='__main__':raise SystemExit(main())
