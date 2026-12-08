"""Fail-closed environment boundaries; DEV keeps its existing dataset and paths."""

import json
import os
from pathlib import Path

from retail.validation import ContractError

PROJECT = Path(__file__).resolve().parents[2]
NAMES = ("dev", "qa", "prod")
DATABASES = {"dev": "RetailPS07Simple", "qa": "RetailPS07QA", "prod": "RetailPS07Prod"}


def name(account=None):
    value = (
        account.get("environment", "dev")
        if account
        else os.environ.get("RETAIL_ENVIRONMENT", "dev")
    )
    if value not in NAMES:
        raise ContractError("Environment must be dev, qa or prod")
    return value


def home(root=PROJECT):
    return Path(os.environ.get("RETAIL_DATA_HOME", str(Path(root) / "data"))).resolve()


def data_root(root=PROJECT, account=None):
    env = name(account)
    base = home(root)
    return base if env == "dev" else base / "environments" / env


def cloud_root(root=PROJECT, account=None):
    env = name(account)
    return data_root(root, account) / ("cloud-dev" if env == "dev" else "cloud")


def prefix(account):
    return "retail/" + name(account)


def source_path(root=PROJECT, account=None):
    env = name(account)
    return Path(root) / "conf" / ("source.local.json" if env == "dev" else f"source.{env}.json")


def load_account(env=None, root=PROJECT):
    env = env or name()
    if env not in NAMES:
        raise ContractError("Unknown deployment environment")
    root = Path(root)
    account = json.loads((root / "conf" / f"azure.{env}.json").read_text(encoding="utf-8"))
    account["environment"] = env
    validate(account, root)
    return account


def validate(account, root=PROJECT):
    env = name(account)
    baseline = json.loads((Path(root) / "conf/azure.dev.json").read_text(encoding="utf-8"))
    for field in (
        "subscription_id",
        "resource_group",
        "databricks_workspace_name",
        "databricks_access_connector",
        "storage_account",
        "databricks_workspace_host",
        "eventhub_namespace",
    ):
        if account.get(field) != baseline[field]:
            raise ContractError("Trial environments must reuse the existing " + field)
    if account.get("catalog") != "retail_" + env or account.get("eventhub_name") != "pos-" + env:
        raise ContractError("Catalog/topic crosses the selected environment")
    base = prefix(account)
    for key, container, tail in (
        ("landing_root", "landing", ""),
        ("reference_root", "landing", "/reference"),
        ("checkpoint_root", "checkpoints", ""),
    ):
        expected = (
            f"abfss://{container}@{account['storage_account']}.dfs.core.windows.net/{base}{tail}"
        )
        if account.get(key) != expected:
            raise ContractError("Cross-environment or invalid " + key)
    source = json.loads(source_path(root, account).read_text(encoding="utf-8"))
    if (
        source["database"] != DATABASES[env]
        or source["eventhub_name"] != account["eventhub_name"]
        or source["source_epoch"] != account["source_epoch"]
    ):
        raise ContractError("Source database/epoch/topic crosses environment boundaries")
    expected_epoch = "retail-simple-v1" if env == "dev" else f"retail-{env}-v1"
    if (
        account["source_epoch"] != expected_epoch
        or account.get("billing_policy") != "protected-free-trial-only"
    ):
        raise ContractError("Invalid source incarnation or trial policy")
    if env != "dev" and account["consumer_group"] != "bronze-" + env:
        raise ContractError("Consumer checkpoint group crosses environments")
    return account


def workflow(root=PROJECT, account=None):
    env = name(account)
    path = Path(root) / "conf" / ("workflow.local.json" if env == "dev" else f"workflow.{env}.json")
    value = json.loads(path.read_text(encoding="utf-8"))
    value["product_cache_delivery"] = str(data_root(root, account) / "reference/product-api-cache")
    return value


def remaining(root, day, limit=12):
    from retail.local_state import writer_lock

    with writer_lock(home(root), "trial-budget.lock"):
        return limit - _budget(root).get(day, 0)


def _budget(root):
    p = home(root) / "state/trial-start-budget.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    legacy = home(root) / "state/databricks/source-scheduler.json"
    return json.loads(legacy.read_text(encoding="utf-8")).get("days", {}) if legacy.exists() else {}


def reserve(root, day, env, limit=12):
    from retail.cdc_pipeline import save_state
    from retail.local_state import writer_lock

    with writer_lock(home(root), "trial-budget.lock"):
        budget = _budget(root)
        if budget.get(day, 0) >= limit:
            raise ContractError("Shared Free Trial daily run-start cap reached across DEV/QA/PROD")
        budget[day] = budget.get(day, 0) + 1
        save_state(home(root) / "state/trial-start-budget.json", budget)
        return budget[day]


def require_execution(account):
    if name(account) == "prod" and not account.get("_prod_approved"):
        raise ContractError(
            "PROD mutations are disabled until explicit production rollout approval"
        )
