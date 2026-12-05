"""Deployment envelope around the unchanged v3 RuntimeConfig."""
from dataclasses import dataclass
import hashlib
import ipaddress
import json
from pathlib import Path
import sys

from compact_behavior.json_value import unique_object
from contracts.userid.validate import validate_record
from contracts.userid.runtime import validate_deployment
from userid_product.storage.protocol import aligned, bounded_int
from . import DEPLOYMENT_VERSION, RuntimeErrorCode


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"),
                      object_pairs_hook=unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError("NONFINITE_JSON")))


def sha(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


def disjoint(*paths):
    roots = [Path(p).resolve() for p in paths]
    if any(a.is_relative_to(b) or b.is_relative_to(a)
           for i, a in enumerate(roots) for b in roots[i + 1:]):
        raise RuntimeErrorCode("INSTALLATION_ROOTS_OVERLAP")
    return roots


@dataclass(frozen=True)
class Settings:
    path: Path
    body: dict

    @classmethod
    def load(cls, path):
        path = Path(path).resolve()
        b = read_json(path)
        validate_deployment(b)
        required = {"deployment_version", "runtime", "python_executable", "secrets_file",
                    "source_start_ns", "bind_host", "reviewer", "source_budget_seconds",
                    "source_page_size", "history", "legacy"}
        if not isinstance(b, dict) or set(b) != required or b["deployment_version"] != DEPLOYMENT_VERSION:
            raise RuntimeErrorCode("DEPLOYMENT_CONFIG_INVALID")
        validate_record(b["runtime"])
        runtime = b["runtime"]
        code, data = disjoint(runtime["code_root"], runtime["data_root"])
        if code != Path(__file__).resolve().parents[2]:
            raise RuntimeErrorCode("CODE_ROOT_MISMATCH")
        if any(not Path(b[k]).is_absolute() for k in ("python_executable", "secrets_file")):
            raise RuntimeErrorCode("ABSOLUTE_RUNTIME_PATH_REQUIRED")
        if Path(b["python_executable"]).absolute() != Path(sys.executable).absolute():
            raise RuntimeErrorCode("PYTHON_EXECUTABLE_MISMATCH")
        if Path(b["secrets_file"]).resolve().is_relative_to(code) or path.is_relative_to(code):
            raise RuntimeErrorCode("PRIVATE_CONFIG_MUST_BE_OUTSIDE_CODE")
        aligned(b["source_start_ns"])
        ipaddress.ip_address(b["bind_host"])
        bounded_int(b["source_budget_seconds"], 15, 600, "SOURCE_BUDGET_INVALID")
        bounded_int(b["source_page_size"], 1, 10000, "SOURCE_PAGE_SIZE_INVALID")
        if not isinstance(b["reviewer"], str) or not 1 <= len(b["reviewer"]) <= 128:
            raise RuntimeErrorCode("REVIEWER_INVALID")
        h = b["history"]
        if h is not None:
            if not isinstance(h, dict) or set(h) != {"start_ns", "end_ns"}:
                raise RuntimeErrorCode("HISTORY_RANGE_INVALID")
            start, end = aligned(h["start_ns"]), aligned(h["end_ns"])
            if not int(b["source_start_ns"]) <= start < end or (end - start) // 300_000_000_000 > 288:
                raise RuntimeErrorCode("HISTORY_RANGE_INVALID")
        if ("history" in runtime["enabled_roles"]) != (h is not None):
            raise RuntimeErrorCode("HISTORY_ROLE_RANGE_MISMATCH")
        legacy = b["legacy"]
        if legacy is not None:
            keys = {"code_root", "project_root", "database_name", "source_schema", "ad_schema", "stream_id", "web_port"}
            if not isinstance(legacy, dict) or set(legacy) != keys:
                raise RuntimeErrorCode("LEGACY_CONFIG_INVALID")
            if any(not Path(legacy[k]).is_absolute() for k in ("code_root", "project_root")):
                raise RuntimeErrorCode("ABSOLUTE_LEGACY_PATH_REQUIRED")
            disjoint(code, data, legacy["code_root"])
            if Path(legacy["project_root"]).resolve() in (code, data) or any(
                    root.is_relative_to(Path(legacy["project_root"]).resolve()) or
                    Path(legacy["project_root"]).resolve().is_relative_to(root) for root in (code, data)):
                raise RuntimeErrorCode("LEGACY_PROJECT_OVERLAP")
            if Path(b["python_executable"]).resolve().is_relative_to(Path(legacy["project_root"]).resolve()):
                raise RuntimeErrorCode("INDEPENDENT_PYTHON_ENVIRONMENT_REQUIRED")
            if legacy["database_name"] == runtime["database_name"]:
                raise RuntimeErrorCode("LEGACY_DATABASE_OVERLAP")
            if type(legacy["web_port"]) is not int or not 1024 <= legacy["web_port"] <= 65535 or legacy["web_port"] == 5022:
                raise RuntimeErrorCode("LEGACY_PORT_OVERLAP")
            from compact_product.config import Config
            Config(source_schema=legacy["source_schema"], ad_schema=legacy["ad_schema"],
                   web_ports=(legacy["web_port"],)).validate()
            if not isinstance(legacy["stream_id"], str) or not 1 <= len(legacy["stream_id"]) <= 128:
                raise RuntimeErrorCode("LEGACY_STREAM_INVALID")
        return cls(path, b)

    @property
    def runtime(self):
        return self.body["runtime"]

    @property
    def code(self):
        return Path(self.runtime["code_root"]).resolve()

    @property
    def data(self):
        return Path(self.runtime["data_root"]).resolve()

    @property
    def instance(self):
        return self.runtime["instance_id"]

    @property
    def scope(self):
        return self.runtime["source_scope"]

    @property
    def config_hash(self):
        return sha(self.body)

    def secrets(self):
        value = read_json(self.body["secrets_file"])
        if not isinstance(value, dict) or set(value) - {"database", "elasticsearch", "web_secret", "web_auth", "maintenance", "legacy_database"}:
            raise RuntimeErrorCode("SECRETS_FILE_INVALID")
        database = value.get("database")
        if not isinstance(database, dict) or database.get("dbname") != self.runtime["database_name"]:
            raise RuntimeErrorCode("DATABASE_CONFIG_MISMATCH")
        secret = value.get("web_secret")
        if not isinstance(secret, str) or len(secret.encode()) < 32:
            raise RuntimeErrorCode("WEB_SECRET_REQUIRED")
        auth = value.get("web_auth")
        if auth is not None and (not isinstance(auth, dict) or set(auth) != {"username", "password"} or
                not isinstance(auth["username"], str) or not 1 <= len(auth["username"]) <= 128 or
                not isinstance(auth["password"], str) or not 16 <= len(auth["password"]) <= 512):
            raise RuntimeErrorCode("WEB_ACCESS_CREDENTIALS_INVALID")
        if (not ipaddress.ip_address(self.body["bind_host"]).is_loopback and auth is None
                and self.runtime['enabled_roles']!=['web']):
            raise RuntimeErrorCode("NON_LOOPBACK_WEB_ACCESS_CREDENTIALS_REQUIRED")
        from userid_product.source import ElasticWindow
        source = value.get("elasticsearch")
        if not isinstance(source, dict) or set(source) - {"host", "index_pattern", "username", "password", "verify_certs"}:
            raise RuntimeErrorCode("SOURCE_CONFIG_INVALID")
        ElasticWindow(source, 0, 300_000_000_000)
        return value
