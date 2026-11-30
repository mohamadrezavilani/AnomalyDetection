"""Shared signal applicability for selection, persistence and pinned display.

Applicability checks are deliberately separate from existence/currentness. The
UI must expose a stored witness that does not substantiate its signal's axis.
"""
from compact_behavior import inquiry
from userid_product.analysis.summary import ip
from userid_product.storage.protocol import FIVE
from userid_product.eligibility import TARGET_METHODS,requested_target


def applicability(finding,behavior):
    if behavior is None:return "MISSING","PINNED_BEHAVIOR_NOT_FOUND"
    at=behavior["occurred_at_ns"];end=int(finding["window_end_ns"])
    start=end-finding["details"]["horizon_windows"]*FIVE
    if at is None or not start<=int(at)<end:return "OUTSIDE_SIGNAL","WITNESS_OUTSIDE_TARGET_PERIOD"
    if "signal_start_ns" in finding["details"] and not int(finding["details"]["signal_start_ns"])<=int(at)<int(finding["details"]["signal_end_ns"]):
        return "OUTSIDE_SIGNAL","WITNESS_OUTSIDE_EVENT_INTERVAL"
    f=behavior["features"];i=behavior["identity"];method=finding["method"]
    attempt=behavior["observations"]["attempt"]
    target_method=method in TARGET_METHODS
    subject_service=attempt["requested_service"] if attempt and target_method else behavior["service_key"]
    if finding["entity_type"]=="ACTOR":
        if (i["status"]!="VALID" or i["actor_key"]!=finding["actor_key"] or i["identity_as_of_ns"] is None
                or int(i["identity_as_of_ns"])>int(at)):return "OUTSIDE_SIGNAL","WITNESS_ACTOR_MISMATCH"
        if method not in ("access_denied_attempts","rate_limit_rejections") and not (target_method and requested_target(behavior)) and not f["actor_eligible"]:
            return "INSUFFICIENT_FEATURES","WITNESS_ACTOR_INELIGIBLE"
    if method=="peer_actor_rate" and behavior["service_key"]!=finding["dimension"]:
        return "OUTSIDE_SIGNAL","WITNESS_SERVICE_MISMATCH"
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
        if not sep or service!=subject_service or axis not in dict(inquiry.ROUTES.get(service,())):
            return "OUTSIDE_SIGNAL","WITNESS_SUBJECT_AXIS_MISMATCH"
        component=f["input"]
        cutoff=(int(at)//FIVE+1)*FIVE if method=="long_target_enumeration" else end
        if (not component["eligibility"]["targets"] or component["observed_at_ns"] is None or int(component["observed_at_ns"])>=cutoff
                or not component["data"].get(inquiry.POLICY,{}).get(axis)):
            return "INSUFFICIENT_FEATURES","WITNESS_SUBJECT_UNAVAILABLE"
        if finding["details"].get("subject_token") and component["data"][inquiry.POLICY][axis]!=finding["details"]["subject_token"]:
            return "OUTSIDE_SIGNAL","WITNESS_SUBJECT_TOKEN_MISMATCH"
    if method in ("response_shape","response_numeric"):
        component=f["output"];axis="shape" if method=="response_shape" else "numeric"
        if (not component["eligibility"][axis] or component["observed_at_ns"] is None or int(component["observed_at_ns"])>=end):
            return "INSUFFICIENT_FEATURES","WITNESS_OUTPUT_UNAVAILABLE"
        if method=="response_numeric" and finding["dimension"] not in component["data"].get("feature_snapshot",{}).get("numeric",{}):
            return "OUTSIDE_SIGNAL","WITNESS_NUMERIC_PATH_MISMATCH"
    if method in ("shared_targets","actor_population","service_population") and (i["status"]!="VALID" or i["identity_as_of_ns"] is None or int(i["identity_as_of_ns"])>int(at)):
        return "INSUFFICIENT_FEATURES","WITNESS_IDENTITY_UNAVAILABLE"
    if method in ("ip_rotation","long_ip_rotation") and ip(behavior,end) is None:
        return "INSUFFICIENT_FEATURES","WITNESS_IP_UNAVAILABLE"
    observations=behavior["observations"]
    if method=="request_span":
        timing=observations["timing"]
        first,last=timing["first_evidence_ns"],timing["last_evidence_ns"]
        if first is None or last is None or not int(first)<=int(last)<end:
            return "INSUFFICIENT_FEATURES","WITNESS_TIMING_UNAVAILABLE"
    if method in ("workflow_change","service_workflow"):
        trace=observations["trace"]
        if trace["limited"] or not trace["entries"] or any(not e["count_complete"] or e["undated"] or e["first_ns"] is None or e["last_ns"] is None or int(e["last_ns"])>=end for e in trace["entries"]):
            return "INSUFFICIENT_FEATURES","WITNESS_TRACE_UNAVAILABLE"
    if method in ("reported_result","otp_result") and not f["result_eligible"]:
        return "INSUFFICIENT_FEATURES","WITNESS_RESULT_UNAVAILABLE"
    if method=="service_latency" and observations["timing"]["reported_duration_ms"] is None:
        return "INSUFFICIENT_FEATURES","WITNESS_TIMING_UNAVAILABLE"
    if method=="business_result" and observations["business"]["status"]!="OBSERVED":
        return "INSUFFICIENT_FEATURES","WITNESS_BUSINESS_UNAVAILABLE"
    return "MATCHES_SIGNAL","PINNED_EVIDENCE"
