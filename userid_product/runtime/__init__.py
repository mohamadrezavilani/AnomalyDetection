"""Independent WP05 lifecycle. Importing this package performs no operations."""

BUILD = "USERID-RUNTIME-20261130-REVIEW2"
from contracts.userid.runtime import DEPLOYMENT_VERSION


class RuntimeErrorCode(ValueError):
    """A public code, never a database exception or a private configuration."""
