"""Revision-derived summaries. Logical requests, never ES document counts.

Entity rows are separate from the small window manifest. Distinct sets are exact
within a declared budget; a truncated set is ineligible for a normal decision.
"""
from collections import Counter
from dataclasses import dataclass
import math

from compact_behavior.extract import digest
from compact_behavior.inquiry import ROUTES
from userid_product.storage.protocol import FIVE
from userid_product.numeric import valid_catalog
from userid_product.eligibility import actor as causal_actor
from .policy import SUMMARY_VERSION
from .statistics import vector, timing
from .target_evidence import empty_counts,operation,add_operation,retain,representative


def entity_id(kind,key):
    return kind+":"+key


def entities_digest(entities):
    return digest([(k,digest(v)) for k,v in sorted(entities.items())])


def ip(body,cutoff):
    context=body["observations"]["request_context"]
    values=context["values"].get("ip",[])
    if any(x=="ip" or x.startswith("ip_") for x in context["limited"]) or len(values)!=1:return None
    value=values[0]
    if (value["undated"] or value["first_ns"] is None or int(value["first_ns"])>=cutoff
            or body["occurred_at_ns"] is None or int(value["first_ns"])>int(body["occurred_at_ns"])
            or not set(value["sources"]).intersection({"log.IP","sql.access.@ipaddress"})):
        return None
    # Network keys are contextual fingerprints, never actor keys.
    return digest([body["source_scope"],"request-ip-1",value["value"]])


def component(body,direction,axis,cutoff):
    value=body["features"][direction]
    return bool(value["eligibility"][axis] and value["observed_at_ns"] is not None
                and int(value["observed_at_ns"])<cutoff)


def _row(kind,key):
    return dict(kind=kind,key=key,count=0,services={},times=[],events=[],ips=[],ip_covered=0,
        actors=[],identity_covered=0,codes={},code_covered=0,shapes={},shape_covered=0,numeric={},numeric_paths_v1={},
        latency=dict(sum=0.,count=0),span=dict(sum=0.,count=0),business={},business_covered=0,workflows={},workflow_covered=0,
        targets={},shared_targets={},attempts={},attempt_times={},attempt_groups={},limited=[],timing=None,sequence={},witnesses=[])


def _inc(row,name,key,amount=1):
    row[name][key]=row[name].get(key,0)+amount


def _limited(row,name):
    if name not in row["limited"]:row["limited"].append(name)


def _distinct(row,name,value,limit):
    values=row[name]
    if value in values:return
    if len(values)>=limit:_limited(row,name)
    else:values.append(value)


def add_targets(row,body,svc,end,policy,*,attempt=False):
    subjects=body["features"]["input"]["data"].get("inquiry_subjects_v1",{})
    trusted_actor=causal_actor(body)
    for axis,_ in ROUTES.get(svc,()):
        token=subjects.get(axis)
        eligible=component(body,"input","targets",end) and isinstance(token,str) and len(token)==64
        name=svc+"::"+axis
        target=row["targets"].setdefault(name,dict(total=0,covered=0,identified_covered=0,attempt_requests=0,counts={},witnesses=[],limited=False,events=[],events_limited=False,
            operations=[],operations_limited=False,operation_counts=empty_counts(),witness_groups={}))
        target["total"]+=1
        if attempt:target["attempt_requests"]+=1
        op=operation(body,eligible);add_operation(target['operation_counts'],op)
        if len(target['operations'])<policy.actor_events:target['operations'].append(op)
        else:target['operations_limited']=True
        if not eligible:continue
        target["covered"]+=1
        if trusted_actor:target["identified_covered"]+=1
        if len(target["counts"])>=policy.distinct_values and token not in target["counts"]:
            target["limited"]=True;continue
        target["counts"][token]=target["counts"].get(token,0)+1
        if len(target["events"])<policy.actor_events:
            target["events"].append([body["occurred_at_ns"],token,body["behavior_key"],body["revision"]])
        else:target["events_limited"]=True
        retain(target,dict(behavior_key=body['behavior_key'],behavior_revision=body['revision']),token)
        if row["kind"]=="SERVICE" and trusted_actor:
            share=row["shared_targets"].setdefault(name,{})
            if token not in share and len(share)>=policy.distinct_values:target["limited"]=True;continue
            values=share.setdefault(token,[])
            if trusted_actor not in values:
                if len(values)>=policy.distinct_values:target["limited"]=True
                else:values.append(trusted_actor)


@dataclass
class Summary:
    manifest: dict
    entities: dict
    evidence: dict


def build(work,policy):
    rows={};evidence={};end=int(work.end_ns);start=int(work.start_ns)
    counts=Counter();seen=set()
    def get(kind,key,body):
        eid=entity_id(kind,key)
        if eid not in rows:rows[eid]=_row(kind,key);evidence[eid]=[]
        evidence[eid].append(body)
        return rows[eid]
    for body in sorted(work.behaviors,key=lambda b:b["behavior_key"]):
        if body["source_scope"]!=work.source_scope or body["behavior_key"] in seen:
            raise ValueError("SUMMARY_SCOPE_OR_LOGICAL_REQUEST_DUPLICATE")
        seen.add(body["behavior_key"]);counts[body["state"]]+=1
        ident=body["identity"];features=body["features"];obs=body["observations"]
        at=int(body["occurred_at_ns"]) if body["occurred_at_ns"] is not None else None
        if at is None or not start<=at<end or body["state"]!="COMPLETE":continue
        trusted_actor=causal_actor(body)
        attempt=obs["attempt"];network=ip(body,end)
        if attempt:
            kind=attempt["kind"]
            row=(get("NETWORK",network,body) if kind=="INVALID_SESSION" and network else
                 get("ACTOR",trusted_actor,body) if kind in ("ACCESS_DENIED","RATE_LIMIT") and trusted_actor else None)
            counts["ATTEMPT_"+kind]+=1
            if row is None:counts["UNATTRIBUTED_"+kind]+=1
            if row is not None:
                add_targets(row,body,attempt["requested_service"],end,policy,attempt=True)
                _inc(row,"attempts",kind)
                values=row["attempt_times"].setdefault(kind,[])
                if len(values)<policy.actor_events:values.append(str(at))
                else:_limited(row,"attempt_times")
                destination=attempt["requested_service"] or body["api"]
                group=row["attempt_groups"].setdefault(kind,{}).setdefault(destination,dict(count=0,first_ns=str(at),last_ns=str(at)))
                group["count"]+=1;group["first_ns"]=str(min(int(group["first_ns"]),at));group["last_ns"]=str(max(int(group["last_ns"]),at))
            continue
        actor=get("ACTOR",trusted_actor,body) if features["actor_eligible"] and trusted_actor else None
        service=get("SERVICE",body["service_key"],body) if features["service_eligible"] and body["service_key"] else None
        if service is not None or body["operation_role"] in ("business","user_management"):
            counts["POPULATION_REQUESTS"]+=1
            if trusted_actor:counts["IDENTIFIED_POPULATION_REQUESTS"]+=1
        if service:
            counts["SERVICE_REQUESTS"]+=1
            if trusted_actor:counts["IDENTIFIED_SERVICE_REQUESTS"]+=1
        if actor:counts["ACTOR_REQUESTS"]+=1
        for row in (actor,service):
            if row is None:continue
            row["count"]+=1
            _inc(row,"services",body["service_key"] or body["api"])
            if len(row["times"])<policy.actor_events:
                row["times"].append(str(at));row["events"].append([str(at),body["service_key"] or body["api"]])
            else:_limited(row,"events")
            if network:
                row["ip_covered"]+=1;_distinct(row,"ips",network,policy.distinct_values)
            if trusted_actor:
                row["identity_covered"]+=1;_distinct(row,"actors",trusted_actor,policy.distinct_values)
            if features["result_eligible"] and body["result"]["api_code"] is not None:
                row["code_covered"]+=1;_inc(row,"codes",body["result"]["api_code"])
            output=features["output"]["data"].get("feature_snapshot")
            if output and component(body,"output","shape",end) and output.get("shape_hash"):
                row["shape_covered"]+=1;_inc(row,"shapes",output["shape_hash"])
            if output and component(body,"output","numeric",end):
                catalog=features["output"]["data"].get("numeric_paths_v1")
                if not valid_catalog(catalog,output["numeric"]):
                    _limited(row,"numeric")
                    catalog=None
                for path,value in output["numeric"].items():
                    if catalog is None:continue
                    if len(row["numeric"])>=128 and path not in row["numeric"]:
                        _limited(row,"numeric");continue
                    stat=row["numeric"].setdefault(path,dict(sum=0.,count=0))
                    row["numeric_paths_v1"][path]=catalog["paths"][path]
                    combined=stat["sum"]+float(value["mean"])
                    if not math.isfinite(combined):
                        _limited(row,"numeric");continue
                    stat["sum"]=combined;stat["count"]+=1
            duration=obs["timing"]["reported_duration_ms"]
            if duration is not None and math.isfinite(duration):
                row["latency"]["sum"]+=duration;row["latency"]["count"]+=1
            first,last=obs["timing"]["first_evidence_ns"],obs["timing"]["last_evidence_ns"]
            if first is not None and last is not None and int(first)<=int(last)<end:
                row["span"]["sum"]+=(int(last)-int(first))/1e6;row["span"]["count"]+=1
            business=obs["business"]
            if business["status"]=="OBSERVED" and business["observed_at_ns"] is not None and int(business["observed_at_ns"])<end:
                row["business_covered"]+=1
                _inc(row,"business",business["provider"]+":"+business["code"]+":"+business["reported_class"])
            trace=obs["trace"]
            paths=sorted((x["path"],x["count"]) for x in trace["entries"] if x["count_complete"] and not x["undated"] and x["first_ns"] is not None and x["last_ns"] is not None and int(x["last_ns"])<end)
            if paths and len(paths)==len(trace["entries"]) and not trace["limited"]:
                row["workflow_covered"]+=1;_inc(row,"workflows",digest(paths))
            add_targets(row,body,body["service_key"],end,policy)
    for eid,row in rows.items():
        ordinary=[b for b in evidence[eid] if b["observations"]["attempt"] is None]
        usable=ordinary if row["kind"]=="ACTOR" else evidence[eid]
        row["witnesses"]=[dict(behavior_key=b["behavior_key"],behavior_revision=b["revision"]) for b in usable[:4]]
        row["times"].sort(key=int);row["events"].sort(key=lambda x:(int(x[0]),x[1]))
        times=list(map(int,row["times"]))
        row["timing"]=timing(times) if "events" not in row["limited"] else None
        if len(times)!=len(set(times)):_limited(row,"order_ambiguous")
        for (_,a),(_,b) in zip(row["events"],row["events"][1:]):
            transition=digest([a,b]);row["sequence"][transition]=row["sequence"].get(transition,0)+1
        for name in ("ips","actors","limited"):row[name].sort()
        for values in row["attempt_times"].values():values.sort(key=int)
        for target in row["targets"].values():
            target["events"].sort(key=lambda event:(int(event[0]),event[2]))
            target['operations'].sort(key=lambda event:int(event[0]))
            target['witnesses']=representative(target['witnesses'],lambda w:target['witness_groups'][w['behavior_key']])
    actors=[r for r in rows.values() if r["kind"]=="ACTOR" and r["count"]]
    # Hash ordering is independent of the arrival order and request time ties.
    reservoir=sorted(actors,key=lambda r:digest([work.start_ns,r["key"]]))[:policy.model_reservoir]
    sequence_pool=Counter();sequence_profiles=[];sequence_limited=False
    for row in actors:
        if not set(row["limited"]) & {"events","order_ambiguous"}:sequence_pool.update(row["sequence"])
    if len(sequence_pool)>256:
        sequence_pool=Counter(dict(sorted(sequence_pool.items())[:256]));sequence_limited=True
    for row in reservoir:
        if len(sequence_profiles)<16 and len(row["sequence"])<=32 and not set(row["limited"]) & {"events","order_ambiguous"}:
            sequence_profiles.append(row["sequence"])
    target_peers={};peer_rates={}
    for row in reservoir:
        for name,value in row["targets"].items():
            if value["limited"] or value["covered"]<policy.coverage*value["total"]:continue
            target_peers.setdefault(name,[]).append(dict(actor_key=row["key"],maximum=max(value["counts"].values(),default=0),distinct=len(value["counts"]),requests=value["covered"]))
        for service,n in row["services"].items():peer_rates.setdefault(service,[]).append(dict(actor_key=row["key"],requests=n))
    manifest=dict(version=SUMMARY_VERSION,policy=policy.model_version,window_start_ns=work.start_ns,
        counts=dict(counts),source_complete=work.source_window["complete"] and work.quarantined_records==0,
        coverage=dict(es_documents=work.source_window.get("source_records"),logical_requests=len(work.behaviors),
            quarantined_records=work.quarantined_records,service_requests=counts["SERVICE_REQUESTS"],
            identified_service_requests=counts["IDENTIFIED_SERVICE_REQUESTS"]),
        actor_population=len(actors),service_population=sum(r["kind"]=="SERVICE" for r in rows.values()),
        actor_vectors=[vector(r) for r in reservoir],
        sequence_pool=dict(sequence_pool),sequence_profiles=sequence_profiles,sequence_limited=sequence_limited,
        actor_scalars=[dict(actor_key=r["key"],count=r["count"],service_traversal=len(r["services"]),ip_rotation=len(r["ips"])
                            if r["ip_covered"]>=policy.coverage*r["count"] and "ips" not in r["limited"] else None,
                            timing=r["timing"]) for r in reservoir],target_peers=target_peers,peer_rates=peer_rates,
        entity_count=len(rows),entities_digest=entities_digest(rows))
    return Summary(manifest,rows,evidence)
