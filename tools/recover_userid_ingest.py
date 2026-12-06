"""One audited extra attempt for a stopped, exhausted EXPIRY1 collector.

Plan by default. --apply preserves the three previous attempts in a private
backup, grants ONE additional attempt at the same frontier, and starts only
the canonical ingest role. No runtime files, schema, cursor or models change.
An external, process-local error observer records exception types and code
locations without exporting messages, SQL, credentials or evidence.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

PACKAGE='e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73'
CONTROLLERS=frozenset(('379e3bde722ab51e113ad78b24052ee798e50043fd7b0f28449d8a1e4994e16e',
                       '2be3d030379d9d50e6e2b2ca246ba4cfaaef95dfabbfc51ff3e4bf4e33c39ebb'))
SCRIPT=Path(__file__).resolve()
PUBLIC_CODES=frozenset(('PINNED_VIEWER_CONTROLLER_REQUIRED','EXHAUSTED_FRESH_JOB_REQUIRED',
    'SOURCE_FRONTIER_MISMATCH','SOURCE_ROLE_ALREADY_RUNNING','ACCEPTED_EXPIRY1_COLLECTOR_REQUIRED',
    'EXISTING_ANALYSIS_REQUIRED','KNOWN_BLOCKED_EXPIRY1_RECORD_REQUIRED',
    'ONE_SHOT_EPISODE_ALREADY_EXISTS_NO_RESET','INGEST_OWNER_CHANGED_EXTERNALLY'))


def exception_details(exc):
    value=dict(error_type=type(exc).__name__)
    for key in ('errno','winerror'):
        if type(getattr(exc,key,None)) is int:value[key]=getattr(exc,key)
    state=getattr(exc,'sqlstate',None)
    if isinstance(state,str) and re.fullmatch('[A-Z0-9]{5}',state):value['sqlstate']=state
    if str(exc) in PUBLIC_CODES or (type(exc).__name__ in ('RuntimeErrorCode','StorageError')
        and type(exc).__module__.startswith('userid_product.') and re.fullmatch('[A-Z0-9_]{1,100}',str(exc))):
        value['code']=str(exc)
    known={'ingest.json','desired.json','analysis.json','supervisor.json','owner.json','deployment.json'}
    name=Path(getattr(exc,'filename','') or '').name
    if name in known:value['control_file']=name
    frames=[];tb=exc.__traceback__
    while tb:
        code=tb.tb_frame.f_code;name=Path(code.co_filename).name
        if re.fullmatch('[A-Za-z_][A-Za-z0-9_]*\\.py',name):
            frames.append(dict(file=name,function=code.co_name,line=tb.tb_lineno))
        tb=tb.tb_next
    value['frames']=frames[-10:]
    return value


OBSERVER='''import importlib.util,json,os,sys
try:
    spec=importlib.util.spec_from_file_location('_p24_recovery_observer',os.environ['P24_INGEST_OBSERVER_SCRIPT'])
    helper=importlib.util.module_from_spec(spec);spec.loader.exec_module(helper)
    from userid_product.runtime import workers
    original=workers.error_code
    original_retry=workers.retryable_source_failure
    def report(exc):
        try:
            print(json.dumps(dict(status='INGEST_DIAGNOSTIC_EXCEPTION',recovery_id=os.environ['P24_INGEST_OBSERVER_ID'],details=helper.exception_details(exc))),flush=True)
        except Exception:pass
    def observed(exc):
        report(exc)
        return original(exc)
    def retryable(exc):
        report(exc)
        return original_retry(exc)
    workers.error_code=observed
    workers.retryable_source_failure=retryable
    print(json.dumps(dict(status='INGEST_DIAGNOSTIC_READY',recovery_id=os.environ['P24_INGEST_OBSERVER_ID'])),flush=True)
except BaseException as exc:
    print(json.dumps(dict(status='INGEST_DIAGNOSTIC_START_FAILED',recovery_id=os.environ.get('P24_INGEST_OBSERVER_ID'),error_type=type(exc).__name__)),flush=True)
    os._exit(79)
'''


def load_controller(path):
    path=Path(path).resolve()
    if hashlib.sha256(path.read_bytes()).hexdigest() not in CONTROLLERS:
        raise ValueError('PINNED_VIEWER_CONTROLLER_REQUIRED')
    spec=importlib.util.spec_from_file_location('_p24_recovery_control',path)
    control=importlib.util.module_from_spec(spec);spec.loader.exec_module(control)
    return control


def extra_attempt(queue,frontier):
    job=(queue.get('jobs') or [{}])[0]
    if (type(job.get('attempts')) is not int or job['attempts']!=3 or job.get('fresh') is not True
        or not isinstance(job.get('start_ns'),str) or not re.fullmatch('[0-9]{1,19}',job['start_ns'])):
        raise ValueError('EXHAUSTED_FRESH_JOB_REQUIRED')
    start=int(job['start_ns'])
    if start%300_000_000_000 or start>int(frontier):raise ValueError('SOURCE_FRONTIER_MISMATCH')
    changed=json.loads(json.dumps(queue))
    if start==int(frontier):
        changed['jobs'][0]['attempts']=2
        changed['manual_retry_episodes']=changed.get('manual_retry_episodes',0)+1
        changed['manual_retry_ns']=str(time.time_ns())
        changed['manual_retry_allowance']=1
        changed['manual_retry_previous_attempts']=3
    return changed


def other_roles(rows):
    result=[]
    for row in rows:
        argv=row.get('argv') or []
        if 'userid_product.runtime' not in argv or '--role' not in argv:continue
        try:role=argv[argv.index('--role')+1]
        except IndexError:continue
        if role in ('analysis','web'):result.append((row['pid'],row['created_at']))
    return sorted(result)


def require_no_source(cfg,rows):
    # Inspect argv as well as canonical ownership: never open a live checkpoint
    # just because an alternative launcher did not match the canonical command.
    for row in rows:
        argv=row.get('argv') or []
        if 'userid_product.runtime' not in argv or '--config' not in argv or '--role' not in argv:continue
        try:
            path=Path(argv[argv.index('--config')+1]).resolve()
            role=argv[argv.index('--role')+1]
        except (IndexError,ValueError):continue
        if path==cfg.path and role in ('ingest','supervisor','history'):
            raise ValueError('SOURCE_ROLE_ALREADY_RUNNING')


def diagnostics(path,recovery_id):
    if not path.exists():return []
    with path.open('rb') as stream:
        stream.seek(0,2);size=stream.tell();stream.seek(max(0,size-262144));raw=stream.read()
    lines=raw.decode('utf-8',errors='replace').splitlines()
    found=[]
    for line in lines:
        try:value=json.loads(line)
        except ValueError:continue
        if isinstance(value,dict) and value.get('recovery_id')==recovery_id and value.get('status') in (
            'INGEST_DIAGNOSTIC_READY','INGEST_DIAGNOSTIC_EXCEPTION','INGEST_DIAGNOSTIC_START_FAILED'):
            found.append(value)
    return found[-5:]


def start_ingest(cfg,control,folder,recovery_id,token):
    from userid_product.runtime.processes import command
    observer=folder/'observer';observer.mkdir(mode=0o700)
    (observer/'sitecustomize.py').write_text(OBSERVER,encoding='utf-8')
    env=dict(os.environ,PYTHONUTF8='1',PYTHONIOENCODING='utf-8',
        P24_INGEST_OBSERVER_SCRIPT=str(SCRIPT),P24_INGEST_OBSERVER_ID=recovery_id)
    env['PYTHONPATH']=os.pathsep.join([str(observer),str(cfg.code)]+([env['PYTHONPATH']] if env.get('PYTHONPATH') else []))
    with (cfg.data/'logs/ingest.log').open('ab') as log:
        return subprocess.Popen(command(cfg,'ingest',token),cwd=cfg.code,env=env,stdin=subprocess.DEVNULL,
            stdout=log,stderr=subprocess.STDOUT,start_new_session=os.name!='nt',
            creationflags=getattr(subprocess,'CREATE_NEW_PROCESS_GROUP',0)|getattr(subprocess,'DETACHED_PROCESS',0))


def recover(config,controller,*,apply=False,timeout=None):
    c=load_controller(controller)
    path=Path(config).resolve();body=c.read(path)
    root=Path(body['runtime']['code_root']).resolve();sys.path.insert(0,str(root));os.chdir(root)
    info=c.package_info(root)
    if info['package']['source_sha256']!=PACKAGE:raise ValueError('ACCEPTED_EXPIRY1_COLLECTOR_REQUIRED')
    from userid_product.runtime.config import Settings
    from userid_product.runtime.processes import require_prepared
    cfg=Settings.load(path);require_prepared(cfg)
    rows=c.process_rows();analysis=c.role_status(cfg,'analysis',rows)
    if c.role_status(cfg,'ingest',rows)['running']:
        return dict(status='INGEST_ALREADY_RUNNING',source=c.snapshot(cfg),attempt_allowance_changed=False)
    require_no_source(cfg,rows)
    if not analysis['running']:raise ValueError('EXISTING_ANALYSIS_REQUIRED')
    with c.file_lock(cfg.data/'control.lock'):
        require_no_source(cfg,c.process_rows())
        record,queue=c.stopped_ingest(cfg)
        if record.get('package')!=PACKAGE or record.get('state')!='BLOCKED' or record.get('failure') not in ('WORKER_OPERATION_FAILED','POSTGRESQL_57014'):
            raise ValueError('KNOWN_BLOCKED_EXPIRY1_RECORD_REQUIRED')
        source=c.snapshot(cfg);changed=extra_attempt(queue,source['next_ns'])
        start=queue['jobs'][0]['start_ns']
        result=dict(status='INGEST_RECOVERY_PLAN',source_before=source,job_before=queue['jobs'][0],
            explicit_additional_attempts=1 if changed!=queue else 0,original_attempts_preserved_in_backup=True,
            cursor_rewound=False,data_reset=False,model_changed=False,collection_config_changed=False,
            tasks_changed=False,web_stop_requested=False,analysis_stop_requested=False,operational_acceptance=False)
        if not apply:return result
        folder=cfg.path.parent/'ingest-recovery-once'/start
        if folder.exists():raise ValueError('ONE_SHOT_EPISODE_ALREADY_EXISTS_NO_RESET')
        folder.mkdir(parents=True,mode=0o700)
        desired=c.read(cfg.data/'desired.json',{})
        c.save(folder/'before.local.json',dict(record=record,checkpoint=queue,source=source,desired=desired))
        recovery_id=uuid.uuid4().hex;token=uuid.uuid4().hex
        journal=dict(phase='PREPARED',recovery_id=recovery_id,source_before=source,
                     attempts_before=queue['jobs'][0]['attempts'],allowance=result['explicit_additional_attempts'],token=token)
        journal_path=folder/'journal.local.json';c.save(journal_path,journal)
        before_roles=other_roles(rows);config_hash=hashlib.sha256(path.read_bytes()).hexdigest()
        if changed!=queue:c.save(cfg.data/'ingest.json',changed)
        roles=desired.get('roles',[])
        if 'ingest' not in roles:c.save(cfg.data/'desired.json',dict(desired,roles=roles+['ingest']))
        journal['phase']='ALLOWANCE_WRITTEN';c.save(journal_path,journal)
        child=start_ingest(cfg,c,folder,recovery_id,token)
        journal['phase']='STARTED';c.save(journal_path,journal)
    result.update(status='INGEST_RECOVERY_UNCONFIRMED',manual_episode_audited=True,
        attempt_allowance_changed=changed!=queue,report=str(folder/'Result.json'))
    began=time.monotonic();last_progress=0
    deadline=began+(timeout if timeout is not None else cfg.body['source_budget_seconds']+180)
    log=cfg.data/'logs/ingest.log'
    while True:
        rows=c.process_rows();current=c.role_status(cfg,'ingest',rows)
        after=c.snapshot(cfg);result.update(source_after=after,ingest_running=current['running'],
            other_worker_pids_preserved=other_roles(rows)==before_roles,
            collection_config_changed=hashlib.sha256(path.read_bytes()).hexdigest()!=config_hash)
        if current['running'] and current.get('token')!=token:raise ValueError('INGEST_OWNER_CHANGED_EXTERNALLY')
        advanced=int(after['next_ns'])>int(source['next_ns'])
        if advanced:
            result['status']='INGEST_RECOVERY_PUBLISHED' if current['running'] else 'INGEST_PUBLISHED_THEN_STOPPED'
            result['ingest_pid']=current.get('pid');break
        if not current['running'] and (time.monotonic()-began>3 or child.poll() is not None and child.returncode!=0):
            with c.file_lock(cfg.data/'control.lock'):
                require_no_source(cfg,c.process_rows());failed,pending=c.stopped_ingest(cfg)
            matches=failed.get('token')==token
            result.update(status='INGEST_RECOVERY_FAILED',failure_record_matches_attempt=matches,
                          failure=dict(code=failed.get('failure') if matches else 'INGEST_EXITED_BEFORE_NEW_ROLE_RECORD'),
                          job_after=(pending.get('jobs') or [None])[0])
            break
        if time.monotonic()>=deadline:break
        if time.monotonic()-last_progress>=20:
            print(json.dumps(dict(status='INGEST_RECOVERY_PROGRESS',elapsed_seconds=round(time.monotonic()-began,1),
                                  source_next_ns=after['next_ns'])),flush=True)
            last_progress=time.monotonic()
        time.sleep(2)
    result['diagnostics']=diagnostics(log,recovery_id)
    journal['phase']=result['status'];c.save(journal_path,journal);c.save(folder/'Result.json',result)
    return result


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',required=True);p.add_argument('--controller',required=True)
    p.add_argument('--apply',action='store_true');p.add_argument('--timeout-seconds',type=int)
    args=p.parse_args(argv)
    if args.timeout_seconds is not None and not 5<=args.timeout_seconds<=1200:p.error('timeout must be 5..1200 seconds')
    try:result=recover(args.config,args.controller,apply=args.apply,timeout=args.timeout_seconds)
    except Exception as exc:result=dict(status='INGEST_RECOVERY_NOT_COMPLETE',failure=exception_details(exc))
    print(json.dumps(result,ensure_ascii=True,indent=2),flush=True)
    return 0 if result['status'] in ('INGEST_RECOVERY_PLAN','INGEST_RECOVERY_PUBLISHED','INGEST_ALREADY_RUNNING') else 2


if __name__=='__main__':raise SystemExit(main())
