"""Versioned independent PostgreSQL storage. No connection is opened on import."""

STORAGE_VERSION = "userid-storage-1"


class StorageError(ValueError):
    """Public fixed reason code; private values are never included."""


class StaleFence(StorageError):
    """The caller must take a fresh snapshot; no partial commit occurred."""


def __getattr__(name):
    if name == "Database":
        from .database import Database
        return Database
    if name == "Repository":
        from .repository import Repository
        return Repository
    raise AttributeError(name)
