"""All WP03 methods consume the same fenced, past-only snapshot.

Normal/insufficient decisions are counted and hashed in the window receipt;
anomalies are retained as revisioned AnalysisResult DTOs. No current observation
enters a fitted baseline, calibration set or isolation forest.
"""
from collections import Counter
from dataclasses import dataclass
import hashlib
import math
from statistics import median
import time

from compact_ad.forest import SmallIsolationForest
from compact_behavior.extract import canonical, digest
from contracts.userid import CONTRACT_VERSION, FEATURE_VERSION, IDENTITY_POLICY_VERSION
from contracts.userid.validate import validate_record, finding_key
from userid_product.storage.analysis import reference_fingerprint
from userid_product.storage.protocol import FIVE
from .policy import Policy, POLICY_VERSION, SUMMARY_VERSION, METHODS, OTP_APIS,guard_code
from .summary import build, entity_id, _row
from .statistics import robust, distribution_test, vector, burst
from .seasonality import select as seasonal_references
from .periods import collect as collect_period,rolling_targets,reference_peak_usable
from .target_evidence import witnesses as target_witnesses,role,combine_counts,representative


@dataclass
class AnalysisBatch:
    summary: dict
    entities: dict
    findings: list
    health: dict


def _covered(row,numerator,policy):
    return row["count"]>0 and row[numerator]>=policy.coverage*row["count"]


def _target(row,name,policy):
    value=row["targets"].get(name)
    if value and not value["limited"] and value["total"] and value["covered"]>=policy.coverage*value["total"]:
        return value
    return None


def _metric(row,method,dimension,policy):
    if method in ("actor_rate","service_rate"):return row["count"],row["count"]
    if method=="service_traversal":return len(row["services"]),row["count"]
    if method=="ip_rotation":
        return (len(row["ips"]),row["ip_covered"]) if _covered(row,"ip_covered",policy) and "ips" not in row["limited"] else (None,row["ip_covered"])
    if method=="actor_population":
        if row["count"]==0:return 0,0
        return (row.get("actor_count",len(row["actors"])),row["identity_covered"]) if _covered(row,"identity_covered",policy) and "actors" not in row["limited"] else (None,row["identity_covered"])
    if method in ("repeated_target","target_diversity","shared_targets"):
        target=_target(row,dimension,policy)
        if target is None:return None,row["targets"].get(dimension,{}).get("covered",0)
        if method=="repeated_target":return target.get("maximum",max(target.get("counts",{}).values(),default=0)),target["covered"]
        if method=="target_diversity":return target.get("distinct",len(target.get("counts",{}))),target["covered"]
        joint=target.get("identified_covered",0)
        if joint<policy.coverage*target["total"]:return None,joint
        return target.get("shared_max",max(map(len,row["shared_targets"].get(dimension,{}).values()),default=0)),joint
    if method=="response_numeric":
        value=row["numeric"].get(dimension)
        if value and "numeric" not in row["limited"] and value["count"]>=policy.coverage*row["count"]:
            return value["sum"]/value["count"],value["count"]
        return None,value["count"] if value else 0
    if method in ("service_latency","request_span"):
        name="latency" if method=="service_latency" else "span"
        values=row[name]
        return (values["sum"]/values["count"],values["count"]) if values["count"] and values["count"]>=policy.coverage*row["count"] else (None,values["count"])
    if method=="rate_limit_rejections":return row["attempts"].get("RATE_LIMIT",0),row["attempts"].get("RATE_LIMIT",0)
    raise ValueError("UNKNOWN_SCALAR_METHOD")


def evaluate(work,policy=Policy(),*,analyzed_at_ns=None,observe=None):
    guard_code()
    now=str(time.time_ns()) if analyzed_at_ns is None else analyzed_at_ns
    if work.model_version!=policy.model_version or work.summary_version!=SUMMARY_VERSION:
        raise ValueError("ANALYSIS_POLICY_SNAPSHOT_MISMATCH")
    if int(now)<int(work.end_ns):raise ValueError("ANALYSIS_WINDOW_NOT_CLOSED")
    current=build(work,policy)
    if work.actor_references is not None:work.actor_references.begin(work.references)
    references=[]
    for ref in work.references:
        if int(ref["end_ns"])>int(work.start_ns):raise ValueError("FUTURE_REFERENCE")
        if ref["status"]!="AVAILABLE":continue
        manifest=ref["summary"]
        if manifest.get("version")!=SUMMARY_VERSION or manifest.get("policy")!=policy.model_version:
            raise ValueError("REFERENCE_SUMMARY_POLICY_MISMATCH")
        counts=manifest["counts"]
        total=sum(counts.get(k,0) for k in ("COMPLETE","PENDING","CONFLICT","EXPIRED"))
        if manifest["source_complete"] and (not total or counts.get("COMPLETE",0)>=policy.coverage*total):
            if "entities" not in ref:raise ValueError("ENTITY_REFERENCE_PROJECTION_REQUIRED")
            references.append(ref)
    refs={int(r["start_ns"]):r for r in references}
    statrefs,schedule=seasonal_references(references,work.start_ns,policy)
    fingerprint=reference_fingerprint(work)
    rows=dict(current.entities)
    # Retain absent services for volume-drop evaluation. Absence is zero only in
    # a complete source window; absent actor activity is not a personal sample.
    for ref in references:
        for eid,row in ref.get("entities",{}).items():
            if row["kind"]=="SERVICE" and eid not in rows:
                rows[eid]=_row("SERVICE",row["key"]);current.evidence[eid]=[]
    health={m:Counter() for m in METHODS};reasons={m:Counter() for m in METHODS}
    decisions=hashlib.sha256();findings=[];decision_count=0
    forest=None;forest_meta=None
    vectors=[v for r in statrefs for v in r["summary"]["actor_vectors"]]
    split=max(1,len(statrefs)*2//3)
    train_rows=[(r["start_ns"],v) for r in statrefs[:split] for v in r["summary"]["actor_vectors"]][-1024:]
    calibration_rows=[(r["start_ns"],v) for r in statrefs[split:] for v in r["summary"]["actor_vectors"]][-512:]
    used_windows=len({at for at,_ in train_rows+calibration_rows})
    forest_counts=dict(read_windows=len(statrefs),effective_windows=used_windows,
        training_windows=len({at for at,_ in train_rows}),calibration_windows=len({at for at,_ in calibration_rows}),
        training_samples=len(train_rows),calibration_samples=len(calibration_rows),profiles=len(train_rows)+len(calibration_rows))
    if len(statrefs)>=policy.minimum_windows and len(vectors)>=policy.forest_train+policy.forest_calibration:
        train=[v for _,v in train_rows];calibration=[v for _,v in calibration_rows]
        if used_windows>=policy.minimum_windows and len(train)>=policy.forest_train and len(calibration)>=policy.forest_calibration and len(set(map(tuple,train)))>1:
            forest=SmallIsolationForest(trees=32,sample=128,seed=17).fit(train)
            scores=[forest.score(v) for v in calibration]
            forest_meta=(min(1.,max(scores)+.02),len(train)+len(calibration),used_windows)

    def emit(method,row,dimension=None,*,status="INSUFFICIENT_DATA",observed=None,threshold=None,
             reason="REFERENCE_WARMUP",windows=0,samples=0,mode="UNAVAILABLE",center=None,mad=None,
             horizon=1,unit="requests",lower=False,score_kind="ROBUST_UPPER_TAIL",floor=False,witnesses=None,
             coverage_total=None,coverage_eligible=None,reference_counts=None,signal=None,period_witnesses=None,operations=None,period_groups=None):
        nonlocal decision_count
        if unit=="requests":unit={"target_diversity":"targets","long_target_enumeration":"targets",
            "shared_targets":"userids","actor_population":"userids","service_population":"userids",
            "service_traversal":"services","ip_rotation":"ip_addresses","long_ip_rotation":"ip_addresses"}.get(method,unit)
        supplied_witnesses=witnesses if witnesses is not None else row["witnesses"]
        supplied_witnesses=list({(w["behavior_key"],w["behavior_revision"]):w for w in supplied_witnesses}.values())[:64]
        if coverage_total is None:coverage_total=int(observed or 0) if method in ("access_denied_attempts","invalid_session_attempts") else row["count"]
        if coverage_eligible is None:coverage_eligible=coverage_total
        operations=(signal.get('operation_counts') if signal else operations) or (row['targets'].get(dimension,{}).get('operation_counts') if horizon==1 else None)
        if operations and method in ('target_diversity','repeated_target','long_target_enumeration'):
            coverage_total=operations['requests'];coverage_eligible=operations['target_inputs']
            if status in ('NORMAL','ANOMALY') and (not coverage_total or coverage_eligible<policy.coverage*coverage_total):
                status='INSUFFICIENT_DATA';reason='CURRENT_FEATURE_COVERAGE_UNAVAILABLE'
        incomplete_peak=bool(signal and signal.get('incomplete_peak',0)>signal['value'])
        if signal and status=='NORMAL' and (not signal['search_covered'] or incomplete_peak):
            status='INSUFFICIENT_DATA';reason='ROLLING_SEARCH_COVERAGE_UNAVAILABLE'
        counts=current.manifest["counts"]
        total=sum(counts.get(k,0) for k in ("COMPLETE","PENDING","CONFLICT","EXPIRED"))
        if status in ("NORMAL","ANOMALY") and (not current.manifest["source_complete"]
                or total and counts.get("COMPLETE",0)<policy.coverage*total):
            status="INSUFFICIENT_DATA";reason="SOURCE_OPERATION_COVERAGE_UNAVAILABLE"
        value=dict(record_type="AnalysisResult",contract_version=CONTRACT_VERSION,source_scope=work.source_scope,
            finding_revision=1,method=method,model_version=policy.model_version,identity_policy_version=IDENTITY_POLICY_VERSION,
            feature_version=FEATURE_VERSION,actor_key=row["key"] if row["kind"]=="ACTOR" else None,
            service_key=row["key"] if row["kind"]=="SERVICE" else None,window_start_ns=work.start_ns,window_end_ns=work.end_ns,
            status=status,observed=observed,threshold=threshold,reason_code=reason,
            reference=dict(basis="ENGINEERING_FLOOR" if floor else "PAST_DATA" if windows and samples else "UNAVAILABLE",
                           cutoff_ns=work.start_ns,windows=windows,samples=samples,model_version=policy.model_version,
                           feature_version=FEATURE_VERSION,identity_policy_version=IDENTITY_POLICY_VERSION,
                           fingerprint=fingerprint if windows and samples else None),
            witnesses=supplied_witnesses,entity_type=row["kind"],entity_key=row["key"],
            dimension=dimension,source_epoch=work.source_epoch,reference_epoch=work.reference_epoch,
            source_window_revision=work.source_window_revision,analyzed_at_ns=now,
            details=dict(policy_version=POLICY_VERSION,metric=dimension or method,unit=unit,reference_mode=mode,
                         horizon_windows=horizon,coverage_total=coverage_total,coverage_eligible=coverage_eligible,
                         lower_is_anomalous=lower,baseline_median=center,baseline_mad=mad,score_kind=score_kind,
                         limitations=sorted({x.upper() for x in row["limited"]} | ({schedule} if windows and method not in ("long_target_enumeration","long_ip_rotation","multi_scale_rate","service_sequence","timing_regularization") else set()))) )
        value["details"]["reference_counts"]=reference_counts or dict(read_windows=len(references),effective_windows=windows)
        value["details"]["service_role"]=("REQUESTED_OR_EXECUTED" if row["targets"].get(dimension,{}).get("attempt_requests",0) else
            "REQUESTED" if method in ("access_denied_attempts","rate_limit_rejections","invalid_session_attempts") else "EXECUTED")
        if operations:
            value['details'].update(operation_counts=operations,service_role=role(operations))
        if method in ("repeated_target","shared_targets") and dimension in row["targets"] and horizon==1:
            measures=(row["targets"][dimension]["counts"] if method=="repeated_target" else
                {token:len(actors) for token,actors in row["shared_targets"].get(dimension,{}).items()})
            if measures:value["details"]["subject_token"]=min(measures,key=lambda token:(-measures[token],token))
        if signal:
            value["details"].update(signal_start_ns=signal["start_ns"],signal_end_ns=signal["end_ns"])
            if signal["subject_token"]:value["details"]["subject_token"]=signal["subject_token"]
            if not signal['search_covered'] or incomplete_peak:value['details']['limitations'].append('ROLLING_SEARCH_INPUTS_INCOMPLETE')
        from userid_product.evidence import applicability
        candidates=current.evidence.get(entity_id(row["kind"],row["key"]),[])
        if method=="service_population":
            candidates=[b for group in current.evidence.values() for b in group]
        value['witnesses']=target_witnesses(value,candidates)
        if signal:
            value["witnesses"]=signal["witnesses"]
        elif period_witnesses is not None:
            value["witnesses"]=list({(w["behavior_key"],w["behavior_revision"]):w for w in value["witnesses"]+period_witnesses}.values())
        elif horizon>1 and dimension in row["targets"]:
            period_groups={}
            seen={(w["behavior_key"],w["behavior_revision"]) for w in value["witnesses"]}
            for ref in references:
                if int(ref["start_ns"])<int(work.end_ns)-horizon*FIVE:continue
                old=ref.get("entities",{}).get(entity_id(row["kind"],row["key"]))
                period_groups.update((old or {}).get('targets',{}).get(dimension,{}).get('witness_groups',{}))
                for witness in (old or {}).get("targets",{}).get(dimension,{}).get("witnesses",[]):
                    pair=(witness["behavior_key"],witness["behavior_revision"])
                    if pair not in seen:
                        seen.add(pair);value["witnesses"].append(witness)
        if method=='long_target_enumeration' and dimension and horizon>1:
            axis=dimension.rpartition('::')[2]
            wanted={w['behavior_key'] for w in value['witnesses']}
            groups=dict(period_groups or {})
            groups.update({b['behavior_key']:b['features']['input']['data'].get('inquiry_subjects_v1',{}).get(axis)
                for b in candidates if b['behavior_key'] in wanted})
            value['witnesses']=representative(value['witnesses'],lambda w:groups.get(w['behavior_key']))
        value['witnesses']=value['witnesses'][:64]
        if status=="ANOMALY" and not value["witnesses"]:
            if observed==0 and lower and current.manifest["source_complete"] and method in ("service_rate","actor_population","service_population"):
                value["details"]["coverage_evidence"]=dict(version="userid-coverage-evidence-1",source_scope=work.source_scope,
                    window_start_ns=work.start_ns,window_end_ns=work.end_ns,capture_revision=work.capture_revision,
                    certificate_hash=digest(work.source_window),quarantined_records=work.quarantined_records)
            else:
                value.update(status="INSUFFICIENT_DATA",reason_code="MATCHING_SIGNAL_EVIDENCE_UNAVAILABLE")
        status=value["status"];reason=value["reason_code"]
        # Validate *all* decisions, including those represented by the receipt.
        if method == "response_numeric" and dimension in row["numeric_paths_v1"]:
            value["details"]["metric_display"] = row["numeric_paths_v1"][dimension]["display"]
        value["finding_key"] = finding_key(value)
        validate_record(value)
        if observe is not None:
            from copy import deepcopy
            observe(deepcopy(value))
        health[method][status]+=1;reasons[method][reason]+=1;decision_count+=1
        decisions.update(canonical({k:v for k,v in value.items() if k not in ("analyzed_at_ns","source_epoch","reference_epoch")}).encode())
        if status=="ANOMALY":findings.append(value)
        return value

    def prior(row):
        eid=entity_id(row["kind"],row["key"])
        return [(r,r.get("entities",{}).get(eid)) for r in statrefs]

    def refusal_reference(row,kind,destination,floor):
        history=[]
        for ref,old in prior(row):
            if ref["summary"]["counts"].get("UNATTRIBUTED_"+kind,0):continue
            value=(old["attempts"].get(kind,0) if destination is None else old["attempt_groups"].get(kind,{}).get(destination,{}).get("count",0)) if old else 0
            history.append(value)
        if len(history)>=policy.minimum_windows and sum(history)>=policy.minimum_samples:
            threshold,_,_=robust(history,count=True)
            return max(floor,threshold),len(history),sum(history),False
        return floor,0,0,True

    def scalar(method,row,dimension=None):
        observed,n=_metric(row,method,dimension,policy)
        total=row["targets"].get(dimension,{}).get("total",row["count"]) if method in ("repeated_target","target_diversity","shared_targets") else row["attempts"].get("RATE_LIMIT",0) if method=="rate_limit_rejections" else row["count"]
        if observed is None:return emit(method,row,dimension,reason="CURRENT_FEATURE_COVERAGE_UNAVAILABLE",coverage_total=total,coverage_eligible=n)
        history=[];samples=0;windows=set();mode="PERSONAL" if row["kind"]=="ACTOR" else "SERVICE"
        for ref,old in prior(row):
            if old is None:
                if row["kind"]=="SERVICE" and method=="service_rate":history.append(0);windows.add(ref["start_ns"])
                continue
            value,count=_metric(old,method,dimension,policy)
            if value is not None:
                history.append(value);samples+=count;windows.add(ref["start_ns"])
        if row["kind"]=="ACTOR" and (len(windows)<policy.minimum_windows or samples<policy.minimum_samples):
            history=[];samples=0;windows=set();mode="PEER"
            for ref in statrefs:
                added=[]
                if method in ("actor_rate","service_traversal","ip_rotation"):
                    name="count" if method=="actor_rate" else method
                    added=[x[name] for x in ref["summary"]["actor_scalars"] if x["actor_key"]!=row["key"] and x[name] is not None]
                elif method in ("repeated_target","target_diversity"):
                    added=[x["maximum" if method=="repeated_target" else "distinct"] for x in ref["summary"]["target_peers"].get(dimension,[]) if x["actor_key"]!=row["key"]]
                if added:history+=added;samples+=sum(added);windows.add(ref["start_ns"])
        if len(windows)<policy.minimum_windows or samples<policy.minimum_samples:
            return emit(method,row,dimension,observed=observed,coverage_total=total,coverage_eligible=n,windows=len(windows),samples=samples,reference_counts=dict(read_windows=len(statrefs),effective_windows=len(windows),profiles=len(history)))
        if method not in ("actor_rate","service_rate","service_traversal","ip_rotation","actor_population","rate_limit_rejections") and n<policy.minimum_current:
            return emit(method,row,dimension,observed=observed,reason="CURRENT_SAMPLE_WARMUP",coverage_total=total,coverage_eligible=n,windows=len(windows),samples=samples)
        threshold,center,mad=robust(history,multiplier=policy.mad_multiplier,count=method not in ("response_numeric","service_latency","request_span"))
        low,_,_=robust(history,multiplier=policy.mad_multiplier,lower=True,count=method!="response_numeric")
        lower=method in ("service_rate","actor_population","response_numeric") and observed<low
        anomaly=observed>threshold or lower
        witnesses=row["witnesses"]
        if method=="rate_limit_rejections":
            witnesses=[dict(behavior_key=b["behavior_key"],behavior_revision=b["revision"]) for b in current.evidence.get(entity_id(row["kind"],row["key"]),[]) if b["observations"]["attempt"] and b["observations"]["attempt"]["kind"]=="RATE_LIMIT"][:64]

        return emit(method,row,dimension,status="ANOMALY" if anomaly else "NORMAL",observed=observed,
            threshold=low if lower else threshold,reason="LOWER_TAIL" if lower else "UPPER_TAIL" if anomaly else "WITHIN_REFERENCE",
            windows=len(windows),samples=samples,mode=mode,center=center,mad=mad,lower=lower,
            unit="milliseconds" if method in ("service_latency","request_span") else "numeric_value" if method=="response_numeric" else "targets" if method=="target_diversity" else "userids" if method in ("shared_targets","actor_population") else "requests",
            witnesses=witnesses,coverage_total=total,coverage_eligible=n)

    def distribution(method,row,name,coverage):
        if not _covered(row,coverage,policy) or name in row["limited"]:
            return emit(method,row,reason="CURRENT_FEATURE_COVERAGE_UNAVAILABLE",coverage_eligible=row[coverage])
        history=[old[name] for _,old in prior(row) if old and _covered(old,coverage,policy) and name not in old["limited"]]
        result=distribution_test(row[name],history,minimum_windows=policy.minimum_windows,minimum_samples=policy.minimum_samples,minimum_current=policy.minimum_current)
        counts=dict(read_windows=len(statrefs),effective_windows=len(history),training_windows=max(1,len(history)*2//3) if history else 0,
            calibration_windows=len(history)-max(1,len(history)*2//3) if history else 0,
            training_samples=sum(sum(x.values()) for x in history[:max(1,len(history)*2//3)]),
            calibration_samples=sum(sum(x.values()) for x in history[max(1,len(history)*2//3):]))
        if result is None:return emit(method,row,coverage_eligible=row[coverage],windows=len(history),samples=counts["training_samples"]+counts["calibration_samples"],reference_counts=counts)
        score,threshold,center,mad,samples=result
        return emit(method,row,status="ANOMALY" if score>threshold else "NORMAL",observed=score,threshold=threshold,
            reason="DISTRIBUTION_CHANGE" if score>threshold else "WITHIN_REFERENCE",windows=len(history),samples=samples,
            mode="PERSONAL" if row["kind"]=="ACTOR" else "SERVICE",center=center,mad=mad,unit="distance",score_kind="JENSEN_SHANNON_DISTANCE",coverage_eligible=row[coverage],reference_counts=counts)

    def long_period(method,row,horizon,dimension=None):
        if work.long_metrics is not None:
            metric=work.long_metrics[entity_id(row["kind"],row["key"])][str(horizon)+'|'+method+'|'+str(dimension)]
            observed=metric['observed'];counts=dict(read_windows=len(references),effective_windows=metric['windows'],periods=metric['periods'])
            if observed is None:return emit(method,row,dimension,reason="HORIZON_GAP_OR_FEATURE_LIMIT",horizon=horizon,signal=metric.get('signal'),operations=metric.get('operation_counts'))
            if metric['periods']<policy.minimum_periods or metric['samples']<policy.minimum_period_samples:
                return emit(method,row,dimension,observed=observed,horizon=horizon,reason="LONG_REFERENCE_WARMUP",windows=metric['windows'],samples=metric['samples'],reference_counts=counts,signal=metric.get('signal'),operations=metric.get('operation_counts'))
            anomaly=observed>metric['threshold']
            return emit(method,row,dimension,status="ANOMALY" if anomaly else "NORMAL",observed=observed,threshold=metric['threshold'],
                reason="LONG_UPPER_TAIL" if anomaly else "WITHIN_REFERENCE",windows=metric['windows'],samples=metric['samples'],mode="PERSONAL",
                center=metric['center'],mad=metric['mad'],horizon=horizon,reference_counts=counts,
                unit="requests" if method in ("multi_scale_rate","repeated_target") else "targets",period_witnesses=metric['witnesses'],
                signal=metric.get('signal'),operations=metric.get('operation_counts'),period_groups=metric.get('witness_groups'),score_kind="ROLLING_FIVE_MINUTE_TARGET_COUNT" if metric.get('signal') else "ROBUST_UPPER_TAIL")
        # Disjoint blocks; no multiplying a 5m observation into a long horizon.
        rolling=horizon==2 and method in ("target_diversity","repeated_target")
        operations=combine_counts(r.get('targets',{}).get(dimension,{}).get('operation_counts',{}) for r in
            [row]+[ref.get('entities',{}).get(entity_id(row['kind'],row['key']),{}) for ref in references
                if int(ref['start_ns'])>=int(work.end_ns)-horizon*FIVE]) if dimension and len({int(work.start_ns)}|
                {int(ref['start_ns']) for ref in references if int(ref['start_ns'])>=int(work.end_ns)-horizon*FIVE})==horizon else None
        def block(end,with_current=False):
            def lookup(at):
                if with_current and at==int(work.start_ns):return True,row
                ref=refs.get(at)
                if ref is None:return False,None
                return True,ref.get("entities",{}).get(entity_id(row["kind"],row["key"]))
            return rolling_targets(end,lookup,method,dimension,policy) if rolling else collect_period(end,horizon,lookup,method,dimension,policy)
        observed=block(int(work.end_ns),True)
        if observed is None:return emit(method,row,dimension,reason="HORIZON_GAP_OR_FEATURE_LIMIT",horizon=horizon,operations=None if rolling else operations)
        signal=observed if rolling else None
        observed=observed["value"] if rolling else observed[0]
        history=[];samples=0;contributing=set()
        # Leave the target period entirely out of the reference distribution.
        end=int(work.end_ns)-horizon*FIVE
        while end-horizon*FIVE>=int(work.reference_start_ns):
            value=block(end)
            if value is not None and (not rolling or reference_peak_usable(value)):
                history.append(value["value"] if rolling else value[0]);samples+=value["samples"] if rolling else value[1]
                contributing.update(range(end-horizon*FIVE,end,FIVE))
            end-=horizon*FIVE
        counts=dict(read_windows=len(references),effective_windows=len(contributing),periods=len(history))
        if len(history)<policy.minimum_periods or samples<policy.minimum_period_samples:
            return emit(method,row,dimension,observed=observed,horizon=horizon,reason="LONG_REFERENCE_WARMUP",windows=len(contributing),samples=samples,reference_counts=counts,signal=signal,operations=operations)
        threshold,center,mad=robust(history,multiplier=policy.mad_multiplier,count=True)
        used=len(contributing)
        return emit(method,row,dimension,status="ANOMALY" if observed>threshold else "NORMAL",observed=observed,threshold=threshold,
            reason="LONG_UPPER_TAIL" if observed>threshold else "WITHIN_REFERENCE",windows=used,samples=samples,mode="PERSONAL",center=center,mad=mad,horizon=horizon,reference_counts=counts,unit="requests" if method=="repeated_target" or method=="multi_scale_rate" else "targets",signal=signal,operations=operations,score_kind="ROLLING_FIVE_MINUTE_TARGET_COUNT" if rolling else "ROBUST_UPPER_TAIL")

    def target_methods(row):
        for name in sorted(row["targets"]):
            scalar("repeated_target",row,name);scalar("target_diversity",row,name)
            long_period("repeated_target",row,2,name);long_period("target_diversity",row,2,name)
            for horizon in policy.horizons:long_period("long_target_enumeration",row,horizon,name)
        if not row["targets"]:
            for method in ("repeated_target","target_diversity","long_target_enumeration"):emit(method,row,reason="REVIEWED_SUBJECT_AXIS_UNAVAILABLE")

    for eid,row in sorted(rows.items()):
        if row['kind']=='ACTOR' and work.actor_references is not None:work.actor_references.load(eid)
        if row["kind"]=="NETWORK":
            groups=list(row["attempt_groups"].get("INVALID_SESSION",{}).values())
            n=row["attempts"].get("INVALID_SESSION",0)
            span=(max(int(g["last_ns"]) for g in groups)-min(int(g["first_ns"]) for g in groups))/1e9 if groups else 0
            threshold,windows,samples,floor=refusal_reference(row,"INVALID_SESSION",None,policy.invalid_session_floor)
            anomaly=n>=threshold and span>=policy.security_seconds and len(row["witnesses"])>=3
            emit("invalid_session_attempts",row,status="ANOMALY" if anomaly else "NORMAL",observed=n,threshold=threshold,
                reason="VERSIONED_REFUSAL_POLICY" if anomaly else "BELOW_REFUSAL_THRESHOLD_OR_SPAN",windows=windows,samples=samples,
                mode="ENGINEERING_FLOOR" if floor else "NETWORK",floor=floor,score_kind="REFUSAL_COUNT_AND_MINIMUM_SPAN")
            continue
        if row["kind"]=="ACTOR":
            for method,kind,floor in (("access_denied_attempts","ACCESS_DENIED",policy.access_denied_floor),("rate_limit_rejections","RATE_LIMIT",None)):
                if row["attempts"].get(kind):
                    if floor:
                        for destination,group in sorted(row["attempt_groups"][kind].items()):
                            n=group["count"];span=(int(group["last_ns"])-int(group["first_ns"]))/1e9
                            witnesses=[dict(behavior_key=b["behavior_key"],behavior_revision=b["revision"]) for b in current.evidence[eid] if b["observations"]["attempt"] and b["observations"]["attempt"]["kind"]==kind and (b["observations"]["attempt"]["requested_service"] or b["api"])==destination][:64]
                            threshold,windows,samples,use_floor=refusal_reference(row,kind,destination,floor)
                            anomaly=n>=threshold and span>=policy.security_seconds and len(witnesses)>=3
                            emit(method,row,destination,status="ANOMALY" if anomaly else "NORMAL",observed=n,threshold=threshold,
                                reason="VERSIONED_REFUSAL_POLICY" if anomaly else "BELOW_REFUSAL_THRESHOLD_OR_SPAN",windows=windows,samples=samples,
                                mode="ENGINEERING_FLOOR" if use_floor else "PERSONAL",floor=use_floor,witnesses=witnesses,score_kind="REFUSAL_COUNT_AND_MINIMUM_SPAN")
                    else:scalar(method,row)
            target_methods(row)
            if not row["count"]:continue
            for method in ("actor_rate","service_traversal","ip_rotation"):scalar(method,row)
            distribution("service_mix",row,"services","count")
            distribution("workflow_change",row,"workflows","workflow_covered")
            if forest is None:emit("isolation_forest",row,windows=used_windows,samples=len(train_rows)+len(calibration_rows),reference_counts=forest_counts)
            elif row["count"]<policy.minimum_current:emit("isolation_forest",row,reason="CURRENT_SAMPLE_WARMUP",windows=used_windows,samples=len(train_rows)+len(calibration_rows),reference_counts=forest_counts)
            else:
                score=forest.score(vector(row));threshold,samples,windows=forest_meta
                emit("isolation_forest",row,status="ANOMALY" if score>threshold else "NORMAL",observed=score,threshold=threshold,
                    reason="ISOLATION_SCORE_TAIL" if score>threshold else "WITHIN_REFERENCE",windows=windows,samples=samples,mode="PEER",unit="score",score_kind="ISOLATION_PATH_SCORE_NOT_PROBABILITY",reference_counts=forest_counts)
            for service, n in sorted(row["services"].items()):
                peer_rows=[(ref,x) for ref in statrefs for x in ref["summary"]["peer_rates"].get(service,[]) if x["actor_key"]!=row["key"]]
                history=[x["requests"] for _,x in peer_rows]
                contributing=len({r["start_ns"] for r,_ in peer_rows})
                counts=dict(read_windows=len(statrefs),effective_windows=contributing,profiles=len(history),
                    actors=len({x["actor_key"] for _,x in peer_rows}),requests=sum(history))
                if contributing<policy.minimum_windows or len(history)<policy.minimum_samples:
                    emit("peer_actor_rate",row,service,windows=contributing,samples=len(history),reference_counts=counts)
                else:
                    threshold,center,mad=robust(history,count=True)
                    emit("peer_actor_rate",row,service,status="ANOMALY" if n>threshold else "NORMAL",observed=n,threshold=threshold,
                        reason="PEER_RATE_TAIL" if n>threshold else "WITHIN_REFERENCE",windows=contributing,samples=len(history),mode="PEER",center=center,mad=mad,reference_counts=counts)
            for horizon in policy.horizons:
                long_period("multi_scale_rate",row,horizon);long_period("long_ip_rotation",row,horizon)
            _timing(row,references[-288:],policy,emit)
            _sequence(row,references[-288:],policy,emit,work.start_ns)
        else:
            for method in ("service_rate","actor_population","service_latency","request_span"):scalar(method,row)
            for method,name,coverage in (("reported_result","codes","code_covered"),("response_shape","shapes","shape_covered"),
                ("business_result","business","business_covered"),("service_workflow","workflows","workflow_covered")):
                distribution(method,row,name,coverage)
            for path in sorted(row["numeric"]):scalar("response_numeric",row,path)
            if not row["numeric"]:emit("response_numeric",row,reason="CURRENT_FEATURE_COVERAGE_UNAVAILABLE")
            for name in sorted(row["targets"]):scalar("shared_targets",row,name)
            if not row["targets"]:emit("shared_targets",row,reason="REVIEWED_SUBJECT_AXIS_UNAVAILABLE")
            if row["key"] in OTP_APIS:distribution("otp_result",row,"codes","code_covered")
            else:emit("otp_result",row,status="OUT_OF_SCOPE",reason="OTP_VERIFICATION_TRUTH_UNAVAILABLE")
            emit("payment_result",row,status="OUT_OF_SCOPE",reason="FINANCIAL_EVIDENCE_OUT_OF_SCOPE")
    population_row=_row("SERVICE","__source_userid_population__")
    population_row["count"]=current.manifest["counts"].get("POPULATION_REQUESTS",0)
    population_row["identity_covered"]=current.manifest["counts"].get("IDENTIFIED_POPULATION_REQUESTS",0)
    population_row["witnesses"]=[w for r in rows.values() for w in r["witnesses"]][:4]
    population=[r["summary"]["actor_population"] for r in statrefs if (not r["summary"]["counts"].get("POPULATION_REQUESTS",0) or r["summary"]["counts"].get("IDENTIFIED_POPULATION_REQUESTS",0)>=policy.coverage*r["summary"]["counts"]["POPULATION_REQUESTS"])]
    if population_row["count"] and not _covered(population_row,"identity_covered",policy):
        emit("service_population",population_row,reason="IDENTITY_COVERAGE_UNAVAILABLE",coverage_eligible=population_row["identity_covered"])
    elif len(population)>=policy.minimum_windows and sum(population)>=policy.minimum_samples:
        threshold,center,mad=robust(population,count=True);n=current.manifest["actor_population"]
        emit("service_population",population_row,status="ANOMALY" if n>threshold else "NORMAL",observed=n,threshold=threshold,
             reason="POPULATION_TAIL" if n>threshold else "WITHIN_REFERENCE",windows=len(population),samples=sum(population),mode="SERVICE",center=center,mad=mad,unit="userids")
    else:emit("service_population",population_row)
    # A method with no eligible entity remains visibly unassessed.
    if work.actor_references is not None:work.actor_references.finish()
    health={m:dict(health[m] or {"INSUFFICIENT_DATA":1}) for m in METHODS}
    current.manifest.update(health=health,reasons={m:dict(reasons[m] or {"NO_ELIGIBLE_ENTITY":1}) for m in METHODS},
        decision_count=decision_count,decision_digest=decisions.hexdigest(),retention_policy="anomalies-and-health-1")
    from .receipt import certificate
    current.manifest["analysis_receipt"]=certificate(work,current.manifest,current.entities,findings)
    return AnalysisBatch(current.manifest,current.entities,findings,health)


def _timing(row,references,policy,emit):
    current=row["timing"]
    effective=[(ref,x) for ref in references for x in ref["summary"]["actor_scalars"]
        if x.get("actor_key")!=row["key"] and x["timing"] and x["timing"]["gaps"]>=policy.timing_gaps
        and x["timing"]["span"]>=policy.timing_span_seconds]
    past=[x["timing"] for _,x in effective]
    windows=len({ref["start_ns"] for ref,_ in effective})
    counts=dict(read_windows=len(references),effective_windows=windows,profiles=len(past),
        actors=len({x["actor_key"] for _,x in effective}))
    if current is None or current["gaps"]<policy.timing_gaps or current["span"]<policy.timing_span_seconds:
        return emit("timing_regularization",row,reason="ORDER_OR_TIMING_SAMPLE_UNAVAILABLE",windows=windows,samples=len(past),reference_counts=counts)
    if windows<policy.minimum_windows or len(past)<policy.minimum_samples:
        return emit("timing_regularization",row,windows=windows,samples=len(past),reference_counts=counts)
    threshold,center,mad=robust([x["cv"] for x in past],lower=True)
    anomaly=current["cv"]<threshold and current["median"]<median(x["median"] for x in past)
    return emit("timing_regularization",row,status="ANOMALY" if anomaly else "NORMAL",observed=current["cv"],threshold=threshold,
        reason="REGULAR_AND_FASTER_THAN_PAST" if anomaly else "WITHIN_REFERENCE",windows=windows,samples=len(past),mode="PEER",center=center,mad=mad,lower=True,unit="coefficient",score_kind="GAP_COEFFICIENT_OF_VARIATION",reference_counts=counts)


def _sequence(row,references,policy,emit,start_ns):
    available=[r for r in references if not r["summary"]["sequence_limited"]]
    split=len(available)*2//3;train=Counter();calibration=[];train_windows=set();cal_windows=set();cal_transitions=0
    for ref in available[:split]:
        pool=ref["summary"]["sequence_pool"]
        if sum(pool.values()):train.update(pool);train_windows.add(ref["start_ns"])
    count=sum(train.values())
    def score(sequence):return sum(n for k,n in sequence.items() if train.get(k,0)<3)/max(sum(sequence.values()),1)
    for ref in available[split:]:
        for profile in ref["summary"]["sequence_profiles"]:
            n=sum(profile.values())
            if n>=policy.sequence_current:
                calibration.append(score(profile));cal_windows.add(ref["start_ns"]);cal_transitions+=n
    windows=len(train_windows|cal_windows)
    counts=dict(read_windows=len(references),effective_windows=windows,training_windows=len(train_windows),
        calibration_windows=len(cal_windows),training_samples=count,calibration_samples=cal_transitions,profiles=len(calibration))
    meta=dict(windows=windows,samples=count+cal_transitions,reference_counts=counts)
    if set(row["limited"]) & {"events","order_ambiguous"}:
        return emit("service_sequence",row,reason="ORDER_AMBIGUOUS_OR_TRUNCATED",**meta)
    if windows<policy.sequence_windows or count<policy.sequence_transitions:
        return emit("service_sequence",row,**meta)
    sequence=Counter(row["sequence"])
    last=next((r for r in available if r["end_ns"]==start_ns),None)
    if last:
        old=last.get("entities",{}).get(entity_id("ACTOR",row["key"]))
        if old and old["events"] and row["events"] and not set(old["limited"]) & {"events","order_ambiguous"}:
            left,right=old["events"][-1],row["events"][0]
            if int(left[0])<int(right[0]) and int(right[0])-int(left[0])<=FIVE:sequence[digest([left[1],right[1]])]+=1
    if not calibration or sum(sequence.values())<policy.sequence_current:
        return emit("service_sequence",row,reason="SEQUENCE_CALIBRATION_OR_CURRENT_WARMUP",**meta)
    threshold,center,mad=robust(calibration);threshold=max(.2,threshold);n=score(sequence)
    return emit("service_sequence",row,status="ANOMALY" if n>threshold else "NORMAL",observed=n,threshold=threshold,
        reason="RARE_SERVICE_TRANSITIONS" if n>threshold else "WITHIN_REFERENCE",mode="PEER",center=center,mad=mad,unit="fraction",score_kind="RARE_TRANSITION_FRACTION",**meta)
