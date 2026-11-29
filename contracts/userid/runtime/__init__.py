"""CR-006 deployment envelope. The central v3 RuntimeConfig is unchanged."""
import json
from pathlib import Path
from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from contracts.userid.validate import SCHEMA as CORE, FORMATS, validate_record, ContractViolation

DEPLOYMENT_VERSION = "p24-userid-deployment-1"
ROOT = Path(__file__).with_name("v1")
SCHEMA = json.loads((ROOT / "schema.json").read_text(encoding="utf-8"))
Draft202012Validator.check_schema(SCHEMA)
REGISTRY = Registry().with_resource(CORE["$id"], Resource.from_contents(CORE))
VALIDATOR = Draft202012Validator(SCHEMA, registry=REGISTRY, format_checker=FORMATS)


def validate_deployment(value):
    if next(VALIDATOR.iter_errors(value), None) is not None:
        raise ContractViolation("deployment_schema_violation")
    validate_record(value["runtime"])
    return value
