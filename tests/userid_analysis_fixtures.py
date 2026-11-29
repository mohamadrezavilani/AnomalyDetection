"""Synthetic UserID DTOs and independently assembled causal windows."""
from copy import deepcopy
from dataclasses import replace
import json

from compact_behavior.extract import digest
from contracts.userid.validate import ROOT,key,validate_record
from userid_product.analysis import Policy,SUMMARY_VERSION
from userid_product.numeric import extract as numeric_extract
from userid_product.analysis.summary import build
from userid_product.storage.protocol import AnalysisSnapshot,FIVE
from .userid_storage_fixtures import T

SCOPE="p24:analysis:synthetic"
BASE=json.loads((ROOT/"examples.json").read_text())["Behavior"]


def behavior(n=1,uid="12",*,start=T,offset=1_000_000_000,service="Services.v1/WaterBills",target="one",ip="192.0.2.1",code="G00000",numeric=10.,shape="original",duration=10.):
    b=deepcopy(BASE);rid=f"{n:032x}";at=str(start+offset)
    b.update(source_scope=SCOPE,request_id=rid,behavior_key=key("userid-behavior-1",SCOPE,rid),occurred_at_ns=at,known_at_ns=at,api=service,service_key=service)
    i=b["identity"];i.update(user_id=uid,actor_key=key("userid-actor-1",SCOPE,uid),candidate_user_ids=[uid],identity_as_of_ns=at)
    for e in i["evidence"]:e.update(event_time_ns=at,seen_at_ns=at,request_key=key("userid-request-1",SCOPE,rid),observed_user_id=uid)
    f=b["features"];f["input"]["observed_at_ns"]=at;f["input"]["data"]["inquiry_subjects_v1"]={"WaterBillID":digest(target)}
    f["output"]=deepcopy(f["input"]);f["output"]["data"].pop("inquiry_subjects_v1")
    f["output"]["data"]["feature_snapshot"]["shape_hash"]=digest(shape)
    typed=numeric_extract({"Amount":numeric})
    f["output"]["data"]["feature_snapshot"]["numeric"]=typed["numeric"]
    f["output"]["data"]["numeric_paths_v1"]={"version":typed["version"],"paths":typed["paths"]}
    b["result"].update(api_code=code,api_outcome="REPORTED_SUCCESS" if code=="G00000" else "UNKNOWN")
    o=b["observations"];o["request_context"]["values"]={"ip":[dict(value=ip,sources=["log.IP"],first_ns=at,undated=False)]}
    o["timing"]=dict(reported_duration_ms=duration,first_evidence_ns=str(int(at)-5_000_000),last_evidence_ns=at)
    o["trace"]=dict(limited=False,entries=[dict(path=service,first_ns=at,last_ns=at,undated=False,count=1,count_complete=True)])
    return b


def work(bodies=(),*,start=T,refs=(),policy=Policy()):
    return AnalysisSnapshot(SCOPE,str(start),str(start+FIVE),1,1,1,1,policy.model_version,SUMMARY_VERSION,1,
        str(min((int(r["start_ns"]) for r in refs),default=start)),policy.reference_windows,
        dict(complete=True),tuple(deepcopy(bodies)),tuple(deepcopy(refs)),True)


def reference(bodies,*,start,policy=Policy()):
    w=work(bodies,start=start,policy=policy);s=build(w,policy)
    return dict(start_ns=w.start_ns,end_ns=w.end_ns,status="AVAILABLE",source_window_revision=1,summary_revision=1,
        summary_hash=digest([SUMMARY_VERSION,policy.model_version,s.manifest]),summary_version=SUMMARY_VERSION,
        model_version=policy.model_version,summary=s.manifest,entities=s.entities)


def history(windows=12,actors=3,requests=12,*,policy=Policy(),start=T,**kwargs):
    refs=[]
    for index in range(windows):
        at=start+index*FIVE
        bodies=[behavior(1+index*100000+a*1000+n,str(12+a),start=at,offset=(n+1)*2_000_000_000,**kwargs) for a in range(actors) for n in range(requests)]
        refs.append(reference(bodies,start=at,policy=policy))
    return refs
