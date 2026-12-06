"""Install the existing viewer with a fifteen-second page budget; web only."""
import argparse
from copy import deepcopy
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import time
from urllib.request import build_opener,ProxyHandler,Request
from urllib.error import HTTPError

RELEASE='97b21b09693376737bcfa2310e5b3ee98dc642d3'
OLD_SHA='4ba247ac31b70a96d58574098d30698da4987703b90198dc65f017f731227e38'
PREVIOUS_SHA='5ae520bbfead2cd0cda0f4f917720ed263d3c69b93a4caded39c5a31e11931c9'
NEW_SHA='c889580486c52936428182fbbaf938064eab2adcf09c480353cd837d3bc4f35c'
BASE_SHAS=(OLD_SHA,PREVIOUS_SHA)
HELPER_SHA='74852e281b5f6c436002fb40f97db289be91c96f7b7006aaec866fd879a13693'
SCRIPT=Path(__file__).resolve()


def load(helper,controller):
    path=Path(helper).resolve()
    if hashlib.sha256(path.read_bytes()).hexdigest()!=HELPER_SHA:raise ValueError('PINNED_RECOVERY_HELPER_REQUIRED')
    spec=importlib.util.spec_from_file_location('_web15_helper',path);h=importlib.util.module_from_spec(spec);spec.loader.exec_module(h)
    c=h.load_controller(controller);c.SCRIPT=SCRIPT;c.RELEASE=RELEASE
    return h,c


def processing(rows):
    found=[]
    for row in rows:
        args=row.get('argv') or []
        if 'userid_product.runtime' not in args or '--role' not in args:continue
        role=args[args.index('--role')+1]
        if role in ('ingest','analysis'):found.append((row['pid'],row['created_at'],role))
    return sorted(found)


def discover(c):
    paths=set()
    for row in c.process_rows():
        args=row.get('argv') or []
        if 'userid_product.runtime' not in args or '--role' not in args or '--config' not in args:continue
        if args[args.index('--role')+1]=='web':paths.add(str(Path(args[args.index('--config')+1]).resolve()))
    if len(paths)!=1:raise ValueError('ONE_ACTIVE_USERID_WEB_REQUIRED')
    path=Path(paths.pop());body=c.read(path)
    if body['runtime']['enabled_roles']!=['web'] or body['legacy'] is not None:raise ValueError('INDEPENDENT_WEB_CONFIGURATION_REQUIRED')
    return path,body


def http(config,path):
    host=config['bind_host'];host='127.0.0.1' if host=='0.0.0.0' else host
    if ':' in host:host='['+host+']'
    began=time.monotonic()
    try:
        with build_opener(ProxyHandler({})).open(Request('http://'+host+':5022'+path),timeout=20) as r:
            r.read(4_194_305)
            return dict(http_status=r.status,read_budget_ms=int(r.headers.get('X-P24-Read-Budget-Ms','0')),seconds=round(time.monotonic()-began,3))
    except HTTPError as exc:
        return dict(http_status=exc.code,read_budget_ms=int(exc.headers.get('X-P24-Read-Budget-Ms','0')),seconds=round(time.monotonic()-began,3))


def control(envelope,c):
    if envelope['sha'] not in (*BASE_SHAS,NEW_SHA):raise ValueError('PINNED_WEB_RUNTIME_REQUIRED')
    if envelope['action'] not in ('package','inspect','init-web','start-web','stop-web'):
        raise ValueError('WEB_ONLY_ACTION_REQUIRED')
    if envelope['action']!='package':
        body=c.read(envelope['config'])
        if body['runtime']['enabled_roles']!=['web'] or body['legacy'] is not None:raise ValueError('WEB_ONLY_CONFIGURATION_REQUIRED')
    return c.control(envelope)


def install(helper,controller,*,apply=False,release=None,state=None):
    h,c=load(helper,controller);old_config,body=discover(c);old_root=Path(body['runtime']['code_root'])
    baseline=dict(helper=str(Path(helper).resolve()),controller=str(Path(controller).resolve()))
    def call(root,config,sha,action):return c.rpc(root,config,sha,action,baseline=baseline)
    old=None
    for old_sha in (*BASE_SHAS,NEW_SHA):
        try:old=call(old_root,old_config,old_sha,'inspect');break
        except c.ControllerFailure as exc:
            if exc.details.get('code')!='PINNED_RUNTIME_REQUIRED':raise
    if old is None:raise ValueError('KNOWN_VIEWER_RUNTIME_REQUIRED')
    if old_sha==NEW_SHA:
        health=http(body,'/healthz')
        if health['http_status']!=200 or health['read_budget_ms']!=15000:raise ValueError('ACTIVE_PAGE_BUDGET_NOT_VERIFIED')
        return dict(status='USERID_WEB_TIMEOUT_15000_ALREADY_ACTIVE',active_web_config=str(old_config),health=health)
    root=Path(release) if release else old_root.parent/('userid-web15-'+RELEASE[:7])
    state=Path(state) if state else Path(body['runtime']['data_root']).parent/('timeout15-'+RELEASE[:7])
    config=state/'private/deployment.json';report=state/'Result.json'
    result=dict(status='USERID_WEB_TIMEOUT_PLAN',page_budget_ms=15000,release_commit=RELEASE,active_web_config=str(config),
        report=str(report),processing_stop_requested=False,source_attempts_changed=False,data_reset=False,legacy_site_changed=False)
    result['source_before']=old['source']
    if not apply:return result
    state.mkdir(parents=True,exist_ok=True);(state/'private').mkdir(exist_ok=True,mode=0o700)
    prior=processing(c.process_rows());switched=False
    with c.file_lock(state/'install.lock'):
        try:
            print(json.dumps(dict(status='WEB_TIMEOUT_PROGRESS',phase='STAGING_WEB_ONLY')),flush=True)
            c.stage(root);new=call(root,None,NEW_SHA,'package')
            if new['model']!=old['model'] or new['requirements']!=old['requirements']:raise ValueError('UNCHANGED_MODELS_AND_DEPENDENCIES_REQUIRED')
            changed=deepcopy(body);changed['runtime'].update(code_root=str(root),data_root=str(state/'data'))
            if c.read(config,changed)!=changed:raise ValueError('NEW_WEB_CONFIGURATION_DIFFERS')
            c.save(config,changed)
            if not (state/'private/before.local.json').exists():c.save(state/'private/before.local.json',old)
            call(root,config,NEW_SHA,'init-web')
            switched=True;call(old_root,old_config,old_sha,'stop-web');started=call(root,config,NEW_SHA,'start-web')
            health=http(changed,'/healthz')
            if health['http_status']!=200 or health['read_budget_ms']!=15000:raise ValueError('ACTIVE_PAGE_BUDGET_NOT_VERIFIED')
            result.update(status='USERID_WEB_TIMEOUT_15000_ACTIVE',web_pid=started['pid'],health=health,pages={})
            for path in ('/cases?view=services','/cases?view=users','/cases?view=all'):
                print(json.dumps(dict(status='WEB_TIMEOUT_PROGRESS',phase='CHECKING_PAGE',path=path)),flush=True)
                try:result['pages'][path]=http(changed,path)
                except Exception as exc:result['pages'][path]=dict(failure=c.failure(exc))
            result['processing_pids_preserved']=processing(c.process_rows())==prior
            result['original_web_configuration_unchanged']=c.read(old_config)==body
            result['source_after']=call(root,config,NEW_SHA,'inspect')['source']
        except Exception as exc:
            result.update(status='USERID_WEB_TIMEOUT_NOT_COMPLETE',failure=c.failure(exc))
            if switched:
                try:
                    call(root,config,NEW_SHA,'stop-web');call(old_root,old_config,old_sha,'start-web')
                    result['previous_web_restored']=True
                except Exception as recovery:result['rollback_failure']=c.failure(recovery)
        c.save(report,result)
    return result


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if argv==['_control']:
        try:
            envelope=json.load(sys.stdin);v=envelope['baseline'];_,c=load(v['helper'],v['controller']);result=control(envelope,c)
        except Exception as exc:
            result=dict(status='CONTROL_FAILED',failure=dict(error_type=type(exc).__name__,code=str(exc) if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() and len(str(exc))<100 else 'PRIVATE_CONTROL_FAILED'))
        print(json.dumps(result));return int(result.get('status')=='CONTROL_FAILED')
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--helper',required=True);p.add_argument('--controller',required=True);p.add_argument('--apply',action='store_true')
    a=p.parse_args(argv)
    try:result=install(a.helper,a.controller,apply=a.apply)
    except Exception as exc:result=dict(status='USERID_WEB_TIMEOUT_NOT_COMPLETE',failure=dict(error_type=type(exc).__name__))
    print(json.dumps(result,ensure_ascii=True,indent=2));return 0 if result['status'] in ('USERID_WEB_TIMEOUT_PLAN','USERID_WEB_TIMEOUT_15000_ACTIVE','USERID_WEB_TIMEOUT_15000_ALREADY_ACTIVE') else 2


if __name__=='__main__':raise SystemExit(main())
