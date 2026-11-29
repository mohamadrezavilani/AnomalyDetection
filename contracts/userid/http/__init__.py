"""CR-005 HTTP envelope v1; the eight core v3 DTOs are unchanged."""
import json
from pathlib import Path
from jsonschema import Draft202012Validator
from referencing import Registry,Resource
from contracts.userid.validate import SCHEMA as CORE,FORMATS,validate_record,ContractViolation

API_VERSION="p24-userid-http-1"
ROOT=Path(__file__).with_name("v1")
SCHEMA=json.loads((ROOT/"schema.json").read_text(encoding="utf-8"))
Draft202012Validator.check_schema(SCHEMA)
REGISTRY=Registry().with_resource(CORE["$id"],Resource.from_contents(CORE))
VALIDATOR=Draft202012Validator(SCHEMA,registry=REGISTRY,format_checker=FORMATS)


def validate_reply(value):
    if next(VALIDATOR.iter_errors(value),None) is not None:raise ContractViolation("http_schema_violation")
    if value["kind"]=="case_detail":
        case=value["data"]["case"];s=value["data"]["summary"]
        validate_record(case)
        if case["source_scope"]!=value["source_scope"] or case["case_key"]!=s["case_key"]:raise ContractViolation("http_case_scope_mismatch")
        for f in case["findings"]+[i["finding"] for i in value["data"]["findings"]]:
            validate_record(f)
            if (f["source_scope"],f["entity_type"],f["entity_key"],f["model_version"])!=(value["source_scope"],s["entity_type"],s["entity_key"],s["model_version"]):
                raise ContractViolation("http_case_entity_mismatch")
        for item in value["data"]["findings"]:
            note=item["latest_feedback"];f=item["finding"]
            if note and (note["finding_key"],note["finding_revision"])!=(f["finding_key"],f["finding_revision"]):
                raise ContractViolation("http_feedback_pin_mismatch")
    if value["kind"]=="behavior":
        validate_record(value["data"]["behavior"])
        if value["data"]["behavior"]["source_scope"]!=value["source_scope"]:raise ContractViolation("http_behavior_scope_mismatch")
    if value["kind"]=="witnesses":
        for item in value["data"]["items"]:
            if item["pinned"]:
                validate_record(item["pinned"])
                if item["pinned"]["source_scope"]!=value["source_scope"] or (item["pinned"]["behavior_key"],item["pinned"]["revision"])!=(item["behavior_key"],item["pinned_revision"]):
                    raise ContractViolation("http_witness_pin_mismatch")
    return value
