"""A stored witness is displayed as pinned evidence, never silently replaced.

Applicability checks are deliberately separate from existence/currentness. The
UI must expose a stored witness that does not substantiate its signal's axis.
"""
from compact_behavior import inquiry
from userid_product.analysis.summary import ip
from userid_product.storage.protocol import FIVE


def applicability(finding,behavior):
    if behavior is None:return "MISSING","PINNED_BEHAVIOR_NOT_FOUND"
    at=behavior["occurred_at_ns"];end=int(finding["window_end_ns"])
    start=end-finding["details"]["horizon_windows"]*FIVE
    if at is None or not start<=int(at)<end:return "OUTSIDE_SIGNAL","WITNESS_OUTSIDE_TARGET_PERIOD"
    f=behavior["features"];i=behavior["identity"];method=finding["method"]
    if finding["entity_type"]=="ACTOR":
        if (i["status"]!="VALID" or i["actor_key"]!=finding["actor_key"] or i["identity_as_of_ns"] is None
                or int(i["identity_as_of_ns"])>int(at)):return "OUTSIDE_SIGNAL","WITNESS_ACTOR_MISMATCH"
        if method not in ("access_denied_attempts","rate_limit_rejections") and not f["actor_eligible"]:
            return "INSUFFICIENT_FEATURES","WITNESS_ACTOR_INELIGIBLE"
    if method=="invalid_session_attempts":
        attempt=behavior["observations"]["attempt"]
        if not attempt or attempt["kind"]!="INVALID_SESSION" or ip(behavior,end)!=finding["entity_key"]:
            return "OUTSIDE_SIGNAL","WITNESS_NETWORK_COHORT_MISMATCH"
    if method in ("access_denied_attempts","rate_limit_rejections"):
        attempt=behavior["observations"]["attempt"]
        if not attempt or attempt["kind"]!={"access_denied_attempts":"ACCESS_DENIED","rate_limit_rejections":"RATE_LIMIT"}[method]:
            return "OUTSIDE_SIGNAL","WITNESS_ATTEMPT_MISMATCH"
        if finding["dimension"] and (attempt["requested_service"] or behavior["api"])!=finding["dimension"]:
            return "OUTSIDE_SIGNAL","WITNESS_DESTINATION_MISMATCH"
    if finding["entity_type"]=="SERVICE" and finding["service_key"]!="__source_userid_population__":
        if behavior["service_key"]!=finding["service_key"]:return "OUTSIDE_SIGNAL","WITNESS_SERVICE_MISMATCH"
    if method in ("target_diversity","repeated_target","long_target_enumeration","shared_targets"):
        service,sep,axis=(finding["dimension"] or "").rpartition("::")
        if not sep or service!=behavior["service_key"] or axis not in dict(inquiry.ROUTES.get(service,())):
            return "OUTSIDE_SIGNAL","WITNESS_SUBJECT_AXIS_MISMATCH"
        component=f["input"]
        cutoff=(int(at)//FIVE+1)*FIVE if method=="long_target_enumeration" else end
        if (not component["eligibility"]["targets"] or component["observed_at_ns"] is None or int(component["observed_at_ns"])>=cutoff
                or not component["data"].get(inquiry.POLICY,{}).get(axis)):
            return "INSUFFICIENT_FEATURES","WITNESS_SUBJECT_UNAVAILABLE"
    if method in ("response_shape","response_numeric"):
        component=f["output"];axis="shape" if method=="response_shape" else "numeric"
        if (not component["eligibility"][axis] or component["observed_at_ns"] is None or int(component["observed_at_ns"])>=end):
            return "INSUFFICIENT_FEATURES","WITNESS_OUTPUT_UNAVAILABLE"
        if method=="response_numeric" and finding["dimension"] not in component["data"].get("feature_snapshot",{}).get("numeric",{}):
            return "OUTSIDE_SIGNAL","WITNESS_NUMERIC_PATH_MISMATCH"
    return "MATCHES_SIGNAL","PINNED_EVIDENCE"


def subjects(finding,behavior):
    service,sep,axis=(finding["dimension"] or "").rpartition("::")
    if not sep or service!=behavior["service_key"]:return []
    component=behavior["features"]["input"];token=component["data"].get(inquiry.POLICY,{}).get(axis)
    names={field for canonical,field in inquiry.ROUTES.get(service,()) if canonical==axis}
    if component["basis"]=="REVIEWED_PROVIDER":
        names={field for (s,_),mapping in inquiry.PROVIDER_FIELDS.items() if s==service for canonical,field in mapping if canonical==axis}
    paths={prefix+n for n in names for prefix in ("","Parameters.")}
    values=[]
    for path,items in component["data"].get("feature_snapshot",{}).get("targets",{}).items():
        if path not in paths:continue
        for item in items:
            value=item.get("value")
            if token and inquiry.token(value)==token and not any(type(v) is type(value) and v==value for v in values):values.append(value)
    return values[:4]
