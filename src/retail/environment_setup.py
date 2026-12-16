"""Prepare isolated QA/PROD metadata inside the existing protected trial services."""

import json

from retail.business import RetailBusiness
from retail.cdc_pipeline import save_state
from retail.databricks_deploy import Workspace
from retail.delivery import publish
from retail.environments import (
    PROJECT,
    data_root,
    home,
    load_account,
    require_execution,
    source_path,
)
from retail.local_workflow import dataset_scope, rows
from retail.reference import generate
from retail.sources import connect_source, load_source_config
from retail.trial_cloud import az_json, protected_trial
from retail.validation import ContractError


def prepare(env="qa"):
    if env not in {"qa", "prod"}:
        raise ContractError("Setup supports only isolated QA/PROD")
    account = load_account(env)
    require_execution(account)
    root = data_root(PROJECT, account)
    source_config = load_source_config(source_path(PROJECT, account))
    dataset_scope(root, source_config, create=True)
    seed = root / "reference/source-seed"
    if not seed.exists():
        products = list(rows(home(PROJECT) / "reference/source-seed/products.ndjson"))[:8]
        codes = {p["barcode"] for p in products}
        catalog = root / "reference/catalog.ndjson"
        catalog.parent.mkdir(parents=True, exist_ok=True)
        catalog.write_text(
            "".join(
                json.dumps(
                    {
                        **{k: p[k] for k in ("barcode", "product_name", "brand", "category")},
                        "source_record_id": env + "-public-cache-" + p["barcode"],
                    }
                )
                + "\n"
                for p in products
            )
        )
        config = json.loads((PROJECT / "conf/local.json").read_text())
        config.update(
            environment=env,
            source_epoch=account["source_epoch"],
            store_count=2,
            warehouse_count=1,
            customer_count=20,
            start_at="2026-12-07T00:00:00.000Z" if env == "qa" else "2026-12-16T00:00:00.000Z",
        )
        config_path = root / "reference/seed-config.json"
        save_state(config_path, config)
        generate(config_path, seed, catalog)
    if not (root / "reference/product-api-cache/manifest.json").exists():
        codes = {p["barcode"] for p in rows(seed / "products.ndjson")}
        responses = []
        for r in rows(home(PROJECT) / "reference/product-api-cache/api_product_responses.ndjson"):
            captures = [
                a.get("response", {}) for a in r.get("original_capture", {}).get("attempts", [])
            ]
            if any(
                str(a.get("code", a.get("product", {}).get("code", ""))) in codes for a in captures
            ):
                responses.append(r)
        if not responses:
            raise ContractError("No matching cached public API responses for environment products")
        publish(
            root / "reference/product-api-cache",
            {"api_product_responses": responses},
            {
                "kind": "CACHED_REST_RESPONSES",
                "live_calls": 0,
                "note": "Separate environment public API cache",
            },
        )
    with connect_source(source_config) as source:
        business = RetailBusiness(source, source_config)
        business.setup()
        result = business.load_seed(seed)
    print(json.dumps({"environment": env, "root": str(root), "seed": result}, default=str))


def configure_cloud(env="qa"):
    if env not in {"qa", "prod"}:
        raise ContractError("Setup supports only isolated QA/PROD")
    account = load_account(env)
    require_execution(account)
    protected_trial(account)
    from azure.identity import AzureCliCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    with (
        AzureCliCredential() as credential,
        DataLakeServiceClient(
            f"https://{account['storage_account']}.dfs.core.windows.net", credential
        ) as service,
    ):
        for container in ("landing", "lakehouse", "checkpoints"):
            directory = service.get_directory_client(container, "retail/" + env)
            if not directory.exists():
                directory.create_directory()
    base = [
        "--resource-group",
        account["resource_group"],
        "--namespace-name",
        account["eventhub_namespace"],
    ]
    namespace = az_json(
        "eventhubs",
        "namespace",
        "show",
        "--resource-group",
        account["resource_group"],
        "--name",
        account["eventhub_namespace"],
    )
    if namespace["sku"]["name"] != "Standard" or namespace["sku"]["capacity"] != 1:
        raise ContractError("Unexpected existing namespace capacity; refusing to change it")
    hubs = az_json("eventhubs", "eventhub", "list", *base)
    if not any(h["name"] == account["eventhub_name"] for h in hubs):
        protected_trial(account)
        az_json(
            "eventhubs",
            "eventhub",
            "create",
            *base,
            "--name",
            account["eventhub_name"],
            "--partition-count",
            "1",
            "--cleanup-policy",
            "Delete",
            "--retention-time",
            "24",
        )
    groups = az_json(
        "eventhubs",
        "eventhub",
        "consumer-group",
        "list",
        *base,
        "--eventhub-name",
        account["eventhub_name"],
    )
    if not any(g["name"] == account["consumer_group"] for g in groups):
        az_json(
            "eventhubs",
            "eventhub",
            "consumer-group",
            "create",
            *base,
            "--eventhub-name",
            account["eventhub_name"],
            "--name",
            account["consumer_group"],
        )
    connector_id = f"/subscriptions/{account['subscription_id']}/resourceGroups/{account['resource_group']}/providers/Microsoft.Databricks/accessConnectors/{account['databricks_access_connector']}"
    connector = az_json("resource", "show", "--ids", connector_id)
    user_id = az_json("ad", "signed-in-user", "show")["id"]
    scope = f"/subscriptions/{account['subscription_id']}/resourceGroups/{account['resource_group']}/providers/Microsoft.EventHub/namespaces/{account['eventhub_namespace']}/eventhubs/{account['eventhub_name']}"
    assignments = az_json("role", "assignment", "list", "--scope", scope, "--include-inherited")
    for principal, role, kind in [
        (user_id, "Azure Event Hubs Data Sender", "User"),
        (user_id, "Azure Event Hubs Data Receiver", "User"),
        (
            connector["identity"]["principalId"],
            "Azure Event Hubs Data Receiver",
            "ServicePrincipal",
        ),
    ]:
        if any(
            a.get("principalId", "").lower() == principal.lower()
            and a.get("roleDefinitionName") in {role, "Azure Event Hubs Data Owner"}
            for a in assignments
        ):
            continue
        protected_trial(account)
        az_json(
            "role",
            "assignment",
            "create",
            "--assignee-object-id",
            principal,
            "--assignee-principal-type",
            kind,
            "--role",
            role,
            "--scope",
            scope,
        )
    return Workspace(account).configure()
