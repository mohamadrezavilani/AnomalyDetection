"""Versioned evidence, statistical readiness and bounded-compute policy."""
from dataclasses import asdict, dataclass
import hashlib
from pathlib import Path
from compact_behavior.extract import digest
from contracts.userid import CONTRACT_VERSION,FEATURE_VERSION,IDENTITY_POLICY_VERSION

POLICY_VERSION = "userid-detectors-1"
SUMMARY_VERSION = "userid-summary-1"


def code_fingerprint():
    root=Path(__file__).resolve().parents[2]
    paths=sorted((root/"userid_product"/"analysis").glob("*.py"))+[
        root/"userid_product"/"subjects.py",root/"userid_product"/"evidence.py",root/"userid_product"/"eligibility.py",root/"userid_product"/"observations.py",root/"userid_product"/"numeric.py",
        root/"userid_product"/"extraction.py",root/"compact_ad"/"forest.py",
        root/"userid_product"/"storage"/"projection.py",
        root/"userid_product"/"storage"/"actor_reference.py",
        root/"compact_product"/"provider_rules.json"]
    return digest([(p.relative_to(root).as_posix(),hashlib.sha256(p.read_text(encoding="utf-8").encode("utf-8")).hexdigest()) for p in paths])


CODE_FINGERPRINT=code_fingerprint()


def guard_code():
    if code_fingerprint()!=CODE_FINGERPRINT:raise ValueError("ANALYSIS_SOURCE_CHANGED_RESTART_REQUIRED")


@dataclass(frozen=True)
class Policy:
    minimum_windows: int = 12
    minimum_periods: int = 3
    minimum_period_samples: int = 3
    minimum_samples: int = 30
    minimum_current: int = 10
    coverage: float = .9
    mad_multiplier: float = 6.
    actor_events: int = 512
    distinct_values: int = 4096
    model_reservoir: int = 128
    forest_train: int = 120
    forest_calibration: int = 40
    sequence_windows: int = 36
    sequence_transitions: int = 500
    sequence_current: int = 3
    timing_gaps: int = 20
    timing_span_seconds: int = 60
    access_denied_floor: int = 20
    invalid_session_floor: int = 100
    security_seconds: int = 30
    # 5m, 1h, 1d, 7d. Long horizons need independent, complete past periods.
    horizons: tuple = (12, 288, 2016)
    reference_windows: int = 8064
    seasonal_dates: int = 4

    def __post_init__(self):
        for key, value in asdict(self).items():
            if key in ("coverage","mad_multiplier","horizons"):
                continue
            if type(value) is not int or value < 1:
                raise ValueError("POSITIVE_POLICY_INTEGER_REQUIRED")
        if not 0 < self.coverage <= 1 or not 0 < self.mad_multiplier < 100:
            raise ValueError("POLICY_STATISTICAL_RANGE")
        if self.actor_events > 4096 or self.distinct_values > 16384 or self.model_reservoir > 256:
            raise ValueError("POLICY_COMPUTE_BUDGET")
        if any(type(x) is not int or x<2 or x>2016 for x in self.horizons):
            raise ValueError("POLICY_HORIZON_RANGE")
        if self.reference_windows>40320 or self.forest_train>1024 or self.forest_calibration>512:
            raise ValueError("POLICY_REFERENCE_OR_MODEL_BUDGET")

    @property
    def model_version(self):
        return "userid-ad-1-" + digest([POLICY_VERSION,CONTRACT_VERSION,FEATURE_VERSION,IDENTITY_POLICY_VERSION,CODE_FINGERPRINT,asdict(self)])[:20]


MODEL_VERSION = Policy().model_version

ACTOR = frozenset(("actor_rate","service_mix","isolation_forest","service_sequence",
    "timing_regularization","repeated_target","target_diversity","long_target_enumeration",
    "rate_limit_rejections","access_denied_attempts","ip_rotation","service_traversal",
    "workflow_change","multi_scale_rate","peer_actor_rate","long_ip_rotation"))
SERVICE = frozenset(("service_rate","reported_result","response_shape","response_numeric",
    "service_latency","service_workflow","actor_population","shared_targets","business_result",
    "request_span","otp_result","payment_result","service_population"))
METHODS = tuple(sorted(ACTOR | SERVICE | {"invalid_session_attempts"}))
OTP_APIS = frozenset(("Core.v1/LoginByOTP",))
