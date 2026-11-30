"""Offline conformance checks for WP00 boundaries; no collector or DB startup.

Schema checks use jsonschema 4.25.1. Semantic checks below define boundary
invariants, not a source extractor, SQL migration, detector or production mode.
"""
from __future__ import annotations

import hashlib
import json
import math
import ntpath
import posixpath
from pathlib import Path, PurePosixPath, PureWindowsPath
import re

from jsonschema import Draft202012Validator, FormatChecker

from . import CONTRACT_VERSION as CONTRACT

CORE_REQUEST_GUID = re.compile(r"(?:[a-fA-F0-9]{32}|[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12})")
FIVE = 300_000_000_000
MAX_INT64 = 2**63 - 1
ROOT = Path(__file__).with_name("v3")
SCHEMA = json.loads((ROOT / "schema.json").read_text(encoding="utf-8"))
FORMATS = FormatChecker()


@FORMATS.checks("positive-int64-decimal")
def positive_int64(value):
    return (isinstance(value, str)
            and re.fullmatch(r"[1-9][0-9]{0,18}", value) is not None
            and int(value) <= MAX_INT64)


@FORMATS.checks("nonnegative-int64-decimal")
def nonnegative_int64(value):
    return (isinstance(value, str)
            and re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is not None
            and int(value) <= MAX_INT64)


Draft202012Validator.check_schema(SCHEMA)
BOUNDARY_VALIDATORS = {
    ref["$ref"].rsplit("/", 1)[1]: Draft202012Validator(
        {"$ref": ref["$ref"], "$defs": SCHEMA["$defs"]}, format_checker=FORMATS)
    for ref in SCHEMA["oneOf"]
}


class ContractViolation(ValueError):
    """A fixed code and field path; never echo private field values."""


def require(condition, code):
    if not condition:
        raise ContractViolation(code)


def _digest(parts):
    data = json.dumps(parts, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def key(namespace, source_scope, value):
    return _digest([namespace, source_scope, value])


def canonical_request_id(value):
    """Accepted Core GUID spellings. Separators are removable only at GUID positions."""
    require(isinstance(value, str) and CORE_REQUEST_GUID.fullmatch(value), "invalid_request_guid")
    canonical = value.replace("-", "").lower()
    require(canonical != "0" * 32, "empty_request_guid")
    return canonical


def document_key(scope, index, document_id):
    return _digest(["userid-document-1", scope, index, document_id])


def finding_key(record):
    """Canonical identity shared by the producer and persistence boundary."""
    return _digest(["userid-finding-1", record["source_scope"], record["window_start_ns"],
                    record["method"], record["entity_type"]+":"+str(record["entity_key"]),
                    record["dimension"], record["details"]["horizon_windows"], record["model_version"]])


def _finite(value, depth=0, budget=None):
    budget = [200000] if budget is None else budget
    budget[0] -= 1
    require(depth <= 40 and budget[0] >= 0, "contract_structure_limit")
    if isinstance(value, float):
        require(math.isfinite(value), "nonfinite_json_number")
    elif isinstance(value, dict):
        require(all(isinstance(k, str) for k in value), "json_keys_must_be_strings")
        for child in value.values():
            _finite(child, depth + 1, budget)
    elif isinstance(value, list):
        for child in value:
            _finite(child, depth + 1, budget)
    else:
        require(value is None or isinstance(value, (str, bool, int)), "non_json_value")


def _identity(identity, scope, request_key):
    require(all(e["request_key"] == request_key for e in identity["evidence"] + identity["kind_evidence"]),
            "identity_witness_belongs_to_another_request")
    require(all(e["source"] == "LOG_METADATA" for e in identity["evidence"]),
            "identity_must_come_from_log_metadata")
    candidates = identity["candidate_user_ids"]
    observed = {e["observed_user_id"] for e in identity["evidence"]
                if e["observed_user_id"] is not None}
    require(set(candidates) == observed, "identity_candidates_need_matching_evidence")
    if identity["status"] == "VALID":
        uid = identity["user_id"]
        require(candidates == [uid], "valid_identity_candidate_mismatch")
        require(identity["actor_key"] == key("userid-actor-1", scope, uid),
                "actor_key_scope_or_value_mismatch")
        times = [int(e["event_time_ns"]) for e in identity["evidence"]
                 if e["observed_user_id"] == uid and e["event_time_ns"] is not None]
        expected = str(min(times)) if times else None
        require(identity["identity_as_of_ns"] == expected, "identity_as_of_evidence_mismatch")
        proofs = identity["kind_evidence"]
        if proofs:
            require(all(e["source"] == "SOURCE_AUTH_STATE" and e["observed_user_id"] == uid
                        for e in proofs), "identity_kind_needs_matching_auth_evidence")
            kinds = {e["observed_kind"] for e in proofs}
            expected_kind = next(iter(kinds)) if len(kinds) == 1 else "UNDETERMINED"
            require(identity["kind"] == expected_kind, "identity_kind_evidence_mismatch")


def _features(features):
    for direction in ("input", "output"):
        component = features[direction]
        snapshot = component["data"].get("feature_snapshot")
        raw=component["data"].get("inquiry_values_v1",{}).get("values",{})
        for axis,values in raw.items():
            for item in values:
                value=item["value"].strip() if isinstance(item["value"],str) else item["value"]
                token=hashlib.sha256(json.dumps(value,ensure_ascii=False).encode()).hexdigest()
                require(token==component["data"].get("inquiry_subjects_v1",{}).get(axis),"subject_value_token_mismatch")
        catalog = component["data"].get("numeric_paths_v1")
        if catalog is not None:
            require(snapshot is not None and set(catalog["paths"]) == set(snapshot["numeric"]),
                    "numeric_path_catalog_mismatch")
            for path_id, descriptor in catalog["paths"].items():
                require(path_id == "np1:" + _digest([catalog["version"], descriptor["segments"]]),
                        "numeric_path_identity_mismatch")
                display = "$" + "".join("[*]" if "array" in s else "["+json.dumps(s["key"],ensure_ascii=False)+"]"
                                         for s in descriptor["segments"])
                if len(display) > 512:
                    display = display[:430]+"…#"+path_id[4:]
                require(descriptor["display"] == display, "numeric_path_display_mismatch")
        eligible = component["eligibility"]
        if snapshot is not None:
            parts = snapshot["completeness"]
            require(snapshot["complete"] == all(p["complete"] for p in parts.values()),
                    "snapshot_completeness_mismatch")
            require(all(p["complete"] == (not p["reasons"]) for p in parts.values()),
                    "axis_limit_reason_mismatch")
        require(all(not enabled or (snapshot is not None and snapshot["completeness"][axis]["complete"])
                    for axis, enabled in eligible.items()), "eligible_axis_needs_complete_snapshot")
        for summary in (snapshot["numeric"].values() if snapshot else ()):
            low, high, mean = summary["min"], summary["max"], summary["mean"]
            require(low <= high, "numeric_summary_inverted_range")
            # A binary float computed as sum/count can round one ULP past an endpoint.
            inside = low <= mean <= high
            if not inside and isinstance(mean, float):
                inside = (math.nextafter(mean, -math.inf) <= high
                          and math.nextafter(mean, math.inf) >= low)
            require(inside, "numeric_mean_outside_range")
        if any(component["eligibility"].values()):
            require(component["status"] in ("AVAILABLE", "PARTIAL")
                    and component["observed_at_ns"] is not None
                    and component["basis"] in ("PUBLIC_API", "BUSINESS_SQL", "REVIEWED_PROVIDER", "REQUESTED_DISPATCH"),
                    "eligible_component_needs_dated_bound_evidence")
    require(not features["account_eligible"] or features["actor_eligible"],
            "account_eligibility_requires_actor")


ACTOR_METHODS = {
    "actor_rate", "service_mix", "isolation_forest", "service_sequence",
    "timing_regularization", "repeated_target", "target_diversity",
    "long_target_enumeration", "rate_limit_rejections", "access_denied_attempts",
    "ip_rotation", "service_traversal", "workflow_change", "multi_scale_rate",
    "peer_actor_rate", "long_ip_rotation",
}


def _analysis(record):
    begin, end = int(record["window_start_ns"]), int(record["window_end_ns"])
    reference = record["reference"]
    entity = record["entity_type"]
    if record["method"] in ACTOR_METHODS:
        require(entity == "ACTOR", "actor_method_entity_mismatch")
    elif record["method"] == "invalid_session_attempts":
        require(entity == "NETWORK", "network_method_entity_mismatch")
    else:
        require(entity == "SERVICE", "service_method_entity_mismatch")
    if entity == "ACTOR":
        require(record["entity_key"] == record["actor_key"], "actor_entity_key_mismatch")
    elif entity == "SERVICE":
        require(record["actor_key"] is None and record["entity_key"] == record["service_key"],
                "service_entity_key_mismatch")
    else:
        require(record["actor_key"] is None, "network_is_not_account")
        if record["entity_key"] is not None:
            require(re.fullmatch(r"[a-f0-9]{64}", record["entity_key"]) is not None,
                    "network_entity_requires_fingerprint")
    require(begin < end, "analysis_window_order")
    require(begin % FIVE == 0 and end == begin + FIVE, "analysis_window_alignment")
    require(record["details"]["coverage_eligible"] <= record["details"]["coverage_total"],
            "analysis_coverage_impossible")
    require(int(reference["cutoff_ns"]) <= begin, "reference_must_not_use_future")
    require(reference["model_version"] == record["model_version"],
            "reference_model_version_mismatch")
    if record["status"] in ("NORMAL", "ANOMALY"):
        require(record["entity_key"] is not None, "evaluated_result_needs_entity")
        require(int(record["analyzed_at_ns"]) >= end, "decision_before_window_close")
        require(record["observed"] is not None and record["threshold"] is not None,
                "decision_needs_measurement_and_threshold")
        require(reference["basis"] != "UNAVAILABLE", "decision_needs_reference_basis")
        if reference["basis"] == "PAST_DATA":
            require(reference["windows"] > 0 and reference["samples"] > 0
                    and reference["fingerprint"] is not None,
                    "statistical_decision_needs_pinned_past_samples")
        else:
            require(record["method"] in ("access_denied_attempts", "invalid_session_attempts"),
                    "engineering_floor_policy_not_defined_for_method")
        if record["status"] == "ANOMALY":
            coverage=record["details"].get("coverage_evidence")
            require(record["witnesses"] or coverage is not None, "anomaly_needs_versioned_witness")
            if coverage is not None:
                require(record["observed"]==0 and record["details"]["lower_is_anomalous"]
                    and record["method"] in ("service_rate","actor_population","service_population")
                    and (coverage["source_scope"],coverage["window_start_ns"],coverage["window_end_ns"])==
                        (record["source_scope"],record["window_start_ns"],record["window_end_ns"]),"coverage_evidence_mismatch")
    details=record["details"]
    if 'operation_counts' in details:
        counts=details['operation_counts']
        require(record['method'] in ('target_diversity','repeated_target','shared_targets','long_target_enumeration')
            and counts['requests']==details['coverage_total']
            and counts['target_inputs']<=counts['requests']
            and counts['executed']+counts['access_denied']+counts['rate_limited']+counts['other_attempts']==counts['requests']
            and counts['reported_success']<=counts['executed'],'target_operation_counts_invalid')
        attempted=counts['requests']-counts['executed']
        expected_role='REQUESTED_OR_EXECUTED' if attempted and counts['executed'] else 'REQUESTED' if attempted else 'EXECUTED'
        require(details.get('service_role')==expected_role,'target_operation_role_mismatch')
    require(("signal_start_ns" in details)==("signal_end_ns" in details),"signal_interval_pair_required")
    if "signal_start_ns" in details:
        first,last=int(details["signal_start_ns"]),int(details["signal_end_ns"])
        require(record["method"] in ("target_diversity","repeated_target") and details["horizon_windows"]==2
            and end-2*300_000_000_000<=first<last<=end and last-first<=300_000_000_000,"invalid_rolling_signal_interval")
    if "subject_token" in details:
        require(record["method"] in ("repeated_target","shared_targets"),"subject_token_method_mismatch")
    require(record["finding_key"] == finding_key(record), "finding_key_mismatch")


def _case(record):
    revisions = {}
    current = {}
    entities = set()
    for finding in record["findings"]:
        _analysis(finding)
        require(finding["source_scope"] == record["source_scope"], "case_source_scope_mismatch")
        require(finding["actor_key"] == record["actor_key"], "case_actor_mismatch")
        entities.add((finding["entity_type"], finding["entity_key"]))
        fid, rev = finding["finding_key"], finding["finding_revision"]
        seen = revisions.setdefault(fid, set())
        require(rev not in seen, "duplicate_finding_revision")
        seen.add(rev)
        if fid not in current or rev > current[fid]["finding_revision"]:
            current[fid] = finding
    require(len(entities) == 1, "case_entity_mismatch")
    for note in record["feedback"]:
        finding = current.get(note["finding_key"])
        require(finding is not None and note["finding_revision"] <= finding["finding_revision"],
                "feedback_must_reference_case_finding_revision")
    if record["state"] == "ACTIVE":
        require(any(f["status"] == "ANOMALY" for f in current.values()),
                "active_case_needs_current_anomaly")


def _runtime_roots(record):
    paths = (record["code_root"], record["data_root"])
    windows = [bool(PureWindowsPath(p).drive or "\\" in p) for p in paths]
    require(windows[0] == windows[1], "runtime_path_styles_must_match")
    pathmod = ntpath if windows[0] else posixpath
    pure_path = PureWindowsPath if windows[0] else PurePosixPath
    roots = []
    for path in paths:
        root = pure_path(pathmod.normpath(path))
        require(root.is_absolute() and chr(0) not in path, "runtime_path_must_be_absolute")
        if windows[0]:
            require(not root.as_posix().startswith(("//?/", "//./")),
                    "runtime_path_needs_drive_or_unc_share")
            require(all(not part.endswith((" ", ".")) and ":" not in part
                        for part in root.parts[1:]), "ambiguous_windows_path_component")
        roots.append(root)
    code, data = roots
    require(not code.is_relative_to(data) and not data.is_relative_to(code),
            "immutable_code_and_mutable_data_must_be_disjoint")


def validate_record(record):
    _finite(record)
    require(isinstance(record, dict) and isinstance(record.get("record_type"), str), "schema_violation")
    validator = BOUNDARY_VALIDATORS.get(record["record_type"])
    require(validator is not None, "schema_violation")
    error = next(validator.iter_errors(record), None)
    if error:
        raise ContractViolation("schema_violation")
    kind = record["record_type"]
    if kind == "SourceRecord":
        origin = record["origin"]
        require(record["document_key"] == document_key(record["source_scope"], origin["_index"], origin["_id"]),
                "document_key_mismatch")
    elif kind == "SourceWindow":
        begin, end = int(record["window_start_ns"]), int(record["window_end_ns"])
        require(begin % FIVE == 0 and end - begin == FIVE, "aligned_five_minute_window_required")
    elif kind == "RequestIdentity":
        require(record["request_key"] == key("userid-request-1", record["source_scope"],
                                            record["request_id"]), "request_key_mismatch")
        _identity(record["identity"], record["source_scope"], record["request_key"])
    elif kind == "FeatureSet":
        _features(record)
    elif kind == "Behavior":
        require(record["behavior_key"] == key("userid-behavior-1", record["source_scope"],
                                             record["request_id"]), "behavior_key_mismatch")
        identity, features = record["identity"], record["features"]
        _identity(identity, record["source_scope"],
                  key("userid-request-1", record["source_scope"], record["request_id"]))
        _features(features)
        known = int(record["known_at_ns"])
        require(all(int(e["seen_at_ns"]) <= known
                    for e in identity["evidence"] + identity["kind_evidence"]),
                "identity_witness_not_known_at_revision")
        require(all(int(e["event_time_ns"]) <= known for e in identity["kind_evidence"]),
                "auth_state_not_known_at_revision")
        for side in ("input", "output"):
            observed_at = features[side]["observed_at_ns"]
            require(observed_at is None or int(observed_at) <= known,
                    "feature_not_known_at_revision")
        if record["occurred_at_ns"] is not None:
            require(int(record["occurred_at_ns"]) <= known, "operation_not_known_at_revision")
        if features["actor_eligible"]:
            require(identity["status"] == "VALID" and record["state"] == "COMPLETE"
                    and record["operation_role"] in ("business", "user_management")
                    and record["api"] is not None and record["occurred_at_ns"] is not None
                    and identity["identity_as_of_ns"] is not None,
                    "actor_eligibility_needs_complete_dated_identity")
            require(int(identity["identity_as_of_ns"]) <= int(record["occurred_at_ns"]),
                    "actor_identity_after_operation")
        if features["account_eligible"]:
            require(identity["kind"] == "ACCOUNT", "account_kind_unverified")
            require(any(int(e["event_time_ns"]) <= int(record["occurred_at_ns"])
                        for e in identity["kind_evidence"]), "account_proof_after_operation")
        if features["service_eligible"]:
            require(record["service_key"] is not None, "eligible_service_needs_service_key")
        if features["service_eligible"] or features["result_eligible"]:
            require(record["state"] == "COMPLETE"
                    and record["operation_role"] in ("business", "user_management")
                    and record["api"] is not None and record["occurred_at_ns"] is not None,
                    "service_eligibility_needs_complete_operation")
        if features["result_eligible"]:
            require(record["result"]["api_code"] is not None, "result_code_unavailable")
        result = record["result"]
        if result["api_outcome"] == "REPORTED_SUCCESS":
            name = result["api_name"] or ""
            require(result["api_code"] == "G00000" and name.isascii() and name.lower() == "successful",
                    "reported_success_needs_exact_code_and_name")
        elif result["api_outcome"] == "REPORTED_FAILURE":
            require(result["api_code"] not in (None, "G00000"),
                    "reported_failure_needs_failure_code")
        attempt = record["observations"]["attempt"]
        observations=record["observations"]
        timing=observations["timing"]
        first,last=timing["first_evidence_ns"],timing["last_evidence_ns"]
        require((first is None)==(last is None),"trace_span_needs_both_endpoints")
        if first is not None:
            require(int(first)<=int(last)<=known,"trace_span_not_known_or_inverted")
        trace=observations["trace"]
        require(len({e["path"] for e in trace["entries"]})==len(trace["entries"]),"duplicate_trace_path")
        for entry in trace["entries"]:
            a,b=entry["first_ns"],entry["last_ns"]
            require((a is None)==(b is None),"trace_path_needs_both_endpoints")
            require(a is None or int(a)<=int(b)<=known,"trace_path_not_known_or_inverted")
            require(entry["count_complete"] or trace["limited"],"partial_trace_count_needs_limitation")
        business=observations["business"]
        require(business["status"]!="OBSERVED" or (all(business[k] is not None for k in ("provider","code","reported_class","observed_at_ns"))
                and int(business["observed_at_ns"])<=known),"reported_business_needs_dated_provenance")
        component=features["input"]
        if component["basis"]=="REQUESTED_DISPATCH":
            require(attempt is not None and attempt["kind"] in ("ACCESS_DENIED","RATE_LIMIT")
                and attempt["requested_service"]==component["data"].get("requested_service"),
                "requested_input_requires_typed_destination")
        if attempt is not None:
            pairs = {"ACCESS_DENIED": ("G00010", "UserAccessObjectsDoesNotContainAccessObject"),
                     "INVALID_SESSION": ("G00002", "SessionIsNotValid"),
                     "VALIDATION_REJECTED": ("G00003", "NullCheckError"),
                     "RATE_LIMIT": ("GR0004", "RequestRateLimiting")}
            require((attempt["result_code"], attempt["symbol"]) == pairs[attempt["kind"]],
                    "attempt_needs_reviewed_code_and_symbol")
            require(record["state"] == "COMPLETE" and record["occurred_at_ns"] == attempt["at_ns"]
                    and record["result"]["api_code"] == attempt["result_code"]
                    and record["result"]["api_name"] == attempt["symbol"],
                    "attempt_needs_matching_public_completion")
            require(not any(features[k] for k in ("actor_eligible", "account_eligible", "service_eligible", "result_eligible"))
                    and not any(features[d]["eligibility"][k] for d in ("input", "output")
                                for k in ("targets", "numeric", "shape")
                                if not (d=="input" and k=="targets" and features[d]["basis"]=="REQUESTED_DISPATCH")),
                    "terminal_refusal_is_not_executed_business")
    elif kind == "AnalysisResult":
        _analysis(record)
    elif kind == "CaseView":
        _case(record)
    elif kind == "RuntimeConfig":
        _runtime_roots(record)


def main():
    samples = json.loads((ROOT / "examples.json").read_text(encoding="utf-8"))
    for sample in samples.values():
        validate_record(sample)
    print(json.dumps({"status": "VALID", "contract": CONTRACT, "records": len(samples)}))


if __name__ == "__main__":
    main()
