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
import sys

RELEASE='e5c7d9519896cd56ecbaeca69a66e785de72cf7a'
WEB_SHA='66583f081ce6662cf967141f3f425685140d30429d7cc5076d39d15fce090acf'
ACCEPTED=('fea774d8816047de6cd7a0d6c87318c4b4186465b0b48a7bd531db9071498e20',
          'e176ffa83f043f8ecadab3e578923ce669e0a871167c4edb6a29b11e8fe88d73')
CONTROLLER_SHA256='2be3d030379d9d50e6e2b2ca246ba4cfaaef95dfabbfc51ff3e4bf4e33c39ebb'
FORMAT='USERID-OPERATOR-VIEWS-1'
SCRIPT=Path(__file__).resolve()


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
    default=SCRIPT.with_name('Install_UserID_Web.py')
    if not default.is_file(): default=SCRIPT.with_name('install_userid_web.py')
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
        from userid_product.web.indexes import prepare_filters
        cfg=Settings.load(envelope['config'])
        if cfg.runtime['enabled_roles']!=['web'] or cfg.body['legacy'] is not None:
            raise ValueError('WEB_ONLY_CONFIGURATION_REQUIRED')
        return prepare_filters(cfg.secrets()['database'],expected_database=cfg.runtime['database_name'],instance_id=cfg.instance,apply=True)
    return c.control(envelope)


def install(current_config,*,controller=None,release=None,state=None,apply=False,rollback=False,observe_seconds=45):
    c,path=load_controller(controller)
    body=c.read(current_config)
    code=Path(body['runtime']['code_root']).resolve()
    # Separate interpreter: never combine two immutable runtime packages.
    old_env=os.environ.get('P24_USERID_VIEWS_CONTROLLER');os.environ['P24_USERID_VIEWS_CONTROLLER']=str(path)
    try:
        info=c.rpc(code,None,'DISCOVER_ACCEPTED_PACKAGE','views-package')
        c.OLD_SHA=info['package']['source_sha256']
        result=c.install(current_config,release=release,state=state,apply=apply,rollback=rollback,observe_seconds=observe_seconds)
        result.update(format=FORMAT,collection_configuration_changed=False,model_changed=False,
                      source_attempts_reset=False,checkpoint_rewritten_by_controller=False)
        if 'ip_index' in result:result['filter_indexes']=result.pop('ip_index')
        if result.get('processing'):
            result['processing_all_running']=all(r['running'] for r in result['processing'].values())
        if result.get('status')=='USERID_FAMILIAR_WEB_ONLINE':result['status']='USERID_OPERATOR_VIEWS_ONLINE'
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
            result=dict(status='CONTROL_FAILED',failure={'error_type':type(exc).__name__})
            if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() and str(exc).isupper():result['failure']['code']=str(exc)
        print(json.dumps(result,ensure_ascii=True));return int(result.get('status')=='CONTROL_FAILED')
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--current-config',required=True);p.add_argument('--web-controller')
    p.add_argument('--release-root');p.add_argument('--state-root');p.add_argument('--observe-seconds',type=int,default=45)
    p.add_argument('--apply',action='store_true');p.add_argument('--rollback',action='store_true')
    a=p.parse_args(argv)
    if not 0<=a.observe_seconds<=300:p.error('observe seconds must be 0..300')
    try:result=install(a.current_config,controller=a.web_controller,release=a.release_root,state=a.state_root,
                       apply=a.apply,rollback=a.rollback,observe_seconds=a.observe_seconds)
    except BaseException as exc:
        result=dict(status='USERID_VIEWS_UPGRADE_FAILED',failure={'error_type':type(exc).__name__})
        if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() and str(exc).isupper():result['failure']['code']=str(exc)
    print(json.dumps(result,ensure_ascii=True,indent=2))
    return 0 if result.get('status') in ('USERID_WEB_INSTALL_PLAN','USERID_OPERATOR_VIEWS_ONLINE','USERID_PREVIOUS_WEB_RESTORED') else 1


if __name__=='__main__':raise SystemExit(main())
