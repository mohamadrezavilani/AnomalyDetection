"""Causal actor and reviewed target rules shared by producers and consumers."""


TARGET_METHODS=frozenset(("target_diversity","repeated_target","long_target_enumeration","shared_targets"))


def actor(body):
    identity=body["identity"];at=body["occurred_at_ns"]
    return (identity["actor_key"] if identity["status"]=="VALID" and at is not None
        and identity["identity_as_of_ns"] is not None and int(identity["identity_as_of_ns"])<=int(at) else None)


def requested_target(body):
    attempt=body["observations"]["attempt"]
    component=body["features"]["input"]
    return bool(attempt and attempt["kind"] in ("ACCESS_DENIED","RATE_LIMIT") and attempt["requested_service"]
        and component["basis"]=="REQUESTED_DISPATCH" and component["eligibility"]["targets"])
