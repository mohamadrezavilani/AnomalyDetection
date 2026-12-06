"""One audited recovery of the stopped isolated EXPIRY2 ingest with bounded COPYs."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import sys

RELEASE='f8d96a28ef4f727711ed264742863bde67c258a4'
OLD_SHA='c659b1eab5843f8ca40e5b149ca591ca7f36a20a2c008fce7a0a559fee62c80f'
NEW_SHA='09cb740a76b668f5e011192eb1c939f3ce6dded7973c0078214a2ea8563494fe'
BASE_SHA='07d6b7447319302c249973be1cc79f57720e485d67b42c84c25624d20a43b1a8'
SCRIPT=Path(__file__).resolve()

PHASE_OBSERVER='''
try:
    import time
    from userid_product.storage import Repository
    old_persist=Repository._persist
    old_batch=Repository._persist_batch
    def phase(self,count):
        print(json.dumps(dict(status='PERSIST_WRITE_PROGRESS',total=self._p24_total,completed_in_transaction=count,committed=False)),flush=True)
    def persist(self,scope,rows):
        if not rows:return old_persist(self,scope,rows)
        self._p24_total=len(rows);self._p24_completed=0;phase(self,0)
        return old_persist(self,scope,rows)
    def batch(self,scope,rows):
        result=old_batch(self,scope,rows)
        self._p24_completed+=len(rows);phase(self,self._p24_completed)
        return result
    Repository._persist=persist
    Repository._persist_batch=batch
except BaseException as exc:
    print(json.dumps(dict(status='INGEST_DIAGNOSTIC_START_FAILED',error_type=type(exc).__name__)),flush=True)
    os._exit(79)
'''


def latest_phase(path):
    if not path.exists():return None
    try:
        with path.open('rb') as f:
            f.seek(0,2);size=f.tell();f.seek(max(0,size-262144));raw=f.read(262144)
    except OSError:return None
    for line in reversed(raw.decode('utf-8',errors='replace').splitlines()):
        try:value=json.loads(line)
        except ValueError:continue
        if (isinstance(value,dict) and value.get('status')=='PERSIST_WRITE_PROGRESS'
            and type(value.get('total')) is int and type(value.get('completed_in_transaction')) is int
            and type(value.get('committed')) is bool
            and 0<=value['completed_in_transaction']<=value['total']):
            return {k:value[k] for k in ('total','completed_in_transaction','committed')}
    return None


def load(path=None,*,log=None):
    default=SCRIPT.with_name('Upgrade_UserID_Ingest.py')
    if not default.exists():default=SCRIPT.with_name('upgrade_userid_ingest.py')
    path=Path(path or os.environ.get('P24_PERSISTENCE_BASE') or default).resolve()
    if hashlib.sha256(path.read_bytes()).hexdigest()!=BASE_SHA:raise ValueError('PINNED_INGEST_UPGRADER_REQUIRED')
    spec=importlib.util.spec_from_file_location('_persist1_base',path);base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)
    base.RELEASE=RELEASE;base.OLD_SHA=OLD_SHA;base.NEW_SHA=NEW_SHA;base.SCRIPT=SCRIPT
    original=base.control
    def control(envelope,h,c):
        if envelope['action']=='old':
            root=Path(envelope['root']).resolve();sys.path.insert(0,str(root));os.chdir(root)
            info=c.package_info(root)
            if envelope['sha']!=OLD_SHA or info['package']['source_sha256']!=OLD_SHA:raise ValueError('STOPPED_EXPIRY2_REQUIRED')
            from userid_product.runtime.config import Settings
            from userid_product.runtime import processes
            cfg=Settings.load(envelope['config']);rows=c.process_rows()
            if cfg.runtime['enabled_roles']!=['ingest'] or cfg.body['legacy'] is not None:raise ValueError('ISOLATED_INGEST_CONFIGURATION_REQUIRED')
            processes.require_prepared(cfg);h.require_no_source(cfg,rows)
            with c.file_lock(cfg.data/'control.lock'):record,queue=c.stopped_ingest(cfg)
            if record.get('state')!='BLOCKED' or record.get('failure')!='POSTGRESQL_57014':raise ValueError('CANCELLED_INGEST_REQUIRED')
            return dict(**info,body=cfg.body,record=record,queue=queue,source=c.snapshot(cfg),others=h.other_roles(rows))
        if envelope['action']=='start':h.OBSERVER+=PHASE_OBSERVER
        return original(envelope,h,c)
    base.control=control
    def progress(phase,**values):
        if log:
            current=latest_phase(log)
            if current:values['persistence']=current
        print(json.dumps(dict(status='PERSIST1_RECOVERY_PROGRESS',phase=phase,**values)),flush=True)
    base.progress=progress
    return base,path


def repair(config,helper,controller,*,apply=False,base_path=None,release=None,state=None,timeout=1200):
    config=Path(config).resolve();body=json.loads(config.read_text(encoding='utf-8-sig'))
    state=Path(state) if state else config.parent/('persist1-'+RELEASE[:7])
    release=Path(release) if release else Path(body['runtime']['code_root']).parent/('userid-ingest-'+RELEASE[:7])
    base,path=load(base_path,log=state/'data/logs/ingest.log')
    prior=os.environ.get('P24_PERSISTENCE_BASE');os.environ['P24_PERSISTENCE_BASE']=str(path)
    try:
        result=base.apply_upgrade(config,helper,controller,apply=apply,release=release,state=state,timeout=timeout)
        result['status']=result['status'].replace('EXPIRY2','PERSIST1')
        result['write_batch_limit']=512;result['writes_remain_in_one_publication_transaction']=True
        result['persistence']=latest_phase(state/'data/logs/ingest.log')
        if result.get('report'):
            _,c=base.load(helper,controller);c.save(Path(result['report']),result)
        return result
    finally:
        if prior is None:os.environ.pop('P24_PERSISTENCE_BASE',None)
        else:os.environ['P24_PERSISTENCE_BASE']=prior


def failure(exc):
    if isinstance(getattr(exc,'details',None),dict):return exc.details
    value=dict(error_type=type(exc).__name__)
    if isinstance(exc,ValueError) and re.fullmatch('[A-Z][A-Z0-9_]{1,99}',str(exc)):value['code']=str(exc)
    return value


def main(argv=None):
    argv=sys.argv[1:] if argv is None else argv
    if argv==['_control']:
        try:
            envelope=json.load(sys.stdin);v=envelope['baseline'];b,_=load();h,c=b.load(v['helper'],v['controller']);result=b.control(envelope,h,c)
        except Exception as exc:result=dict(status='CONTROL_FAILED',failure=failure(exc))
        print(json.dumps(result));return int(result.get('status')=='CONTROL_FAILED')
    p=argparse.ArgumentParser(description=__doc__)
    for key in ('config','helper','controller'):p.add_argument('--'+key,required=True)
    p.add_argument('--base-operator');p.add_argument('--release-root');p.add_argument('--state-root');p.add_argument('--apply',action='store_true')
    a=p.parse_args(argv)
    try:result=repair(a.config,a.helper,a.controller,apply=a.apply,base_path=a.base_operator,release=a.release_root,state=a.state_root)
    except Exception as exc:result=dict(status='PERSIST1_RECOVERY_NOT_COMPLETE',failure=failure(exc))
    print(json.dumps(result,ensure_ascii=True,indent=2));return 0 if result['status'] in ('PERSIST1_INGEST_COLLECTING','PERSIST1_INGEST_ALREADY_RUNNING','PERSIST1_INGEST_UPGRADE_PLAN') else 2


if __name__=='__main__':raise SystemExit(main())
