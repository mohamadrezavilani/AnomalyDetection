"""Synthetic deployment settings; never load production or previous config."""
from copy import deepcopy
import json
from pathlib import Path
import sys

from contracts.userid import CONTRACT_VERSION
from userid_product.runtime import DEPLOYMENT_VERSION
from userid_product.runtime.config import Settings
from .userid_storage_fixtures import T

CODE = Path(__file__).resolve().parents[1]


def configuration(folder, connection=None, *, scope="p24:runtime:test", roles=None, history=None, legacy=None, start=T, instance="wp02-native-test", elastic=None):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    config = dict(deployment_version=DEPLOYMENT_VERSION, runtime=dict(
        record_type="RuntimeConfig", contract_version=CONTRACT_VERSION, instance_id=instance, source_scope=scope,
        database_name=(connection or {}).get("dbname", "p24_userid_test_runtime"), web_port=5022, task_prefix="P24-UserID",
        code_root=str(CODE), data_root=str(folder / "data"), enabled_roles=roles or ["web", "supervisor"],
        overlap_windows=2, pending_wait_windows=6, source_lag_seconds=60),
        python_executable=sys.executable, secrets_file=str(folder / "secrets.json"), source_start_ns=str(start),
        bind_host="127.0.0.1", reviewer="synthetic-runtime-operator", source_budget_seconds=15,
        source_page_size=500, history=history, legacy=legacy)
    secret = dict(database=connection or dict(dbname=config["runtime"]["database_name"]),
        elasticsearch=elastic or dict(host="http://127.0.0.1:9", index_pattern="synthetic-userid-*"),
        web_secret="synthetic-runtime-secret-at-least-32-bytes")
    if connection:
        secret["maintenance"] = {**connection, "dbname": "postgres"}
    (folder / "secrets.json").write_text(json.dumps(secret), encoding="utf-8")
    (folder / "deployment.json").write_text(json.dumps(config), encoding="utf-8")
    return Settings.load(folder / "deployment.json")


def change(cfg, **updates):
    body = deepcopy(cfg.body)
    body.update(updates)
    cfg.path.write_text(json.dumps(body), encoding="utf-8")
    return Settings.load(cfg.path)
