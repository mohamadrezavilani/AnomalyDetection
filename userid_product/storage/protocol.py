"""Storage protocol userid-storage-1; exact times at public Python boundaries."""
from dataclasses import dataclass, field
import re

from userid_product.extraction import Limits
from userid_product.identity import nanoseconds
from . import StorageError

FIVE = 300_000_000_000


def ns(value):
    nanoseconds(value)
    return int(value)


def aligned(value):
    result = ns(value)
    if result % FIVE:
        raise StorageError("ALIGNED_WINDOW_REQUIRED")
    return result


def bounded_int(value, minimum, maximum, code):
    if type(value) is not int or not minimum <= value <= maximum:
        raise StorageError(code)
    return value


def version(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", value):
        raise StorageError("VERSION_INVALID")
    return value


@dataclass(frozen=True)
class StorageLimits:
    extraction: Limits = field(default_factory=Limits)
    source_documents: int = 1_000_000
    dirty_windows: int = 500_000
    expiry_batch: int = 60_000
    manifest_purge_batch: int = 1_000_000
    reference_windows: int = 40320
    findings: int = 10_000
    result_bytes: int = 16_777_216
    summary_bytes: int = 262_144
    entity_rows: int = 200_000
    entity_bytes: int = 134_217_728
    reference_actor_batch: int = 32


@dataclass(frozen=True)
class AnalysisSnapshot:
    source_scope: str
    start_ns: str
    end_ns: str
    source_epoch: int
    reference_epoch: int
    source_window_revision: int
    dirty_version: int
    model_version: str
    summary_version: str
    capture_revision: int
    reference_start_ns: str
    requested_reference_windows: int
    source_window: dict
    behaviors: tuple
    references: tuple
    include_entities: bool = False
    behavior_manifest: tuple = ()
    read_stats: tuple = ()
    quarantined_records: int = 0
    long_metrics: dict | None = None
    projection_digest: str | None = None
    actor_references: object | None = None

    @property
    def fence(self):
        return (self.source_epoch, self.reference_epoch, self.source_window_revision, self.dirty_version)
