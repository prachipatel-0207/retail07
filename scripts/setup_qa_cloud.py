"""Create QA metadata inside existing trial services; never provision another SKU."""

import json

from retail.databricks_deploy import Workspace
from retail.environments import load_account
from retail.trial_cloud import az_json, protected_trial
from retail.validation import ContractError


def main():
    account = load_account("qa")
    protected_trial(account)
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
    for principal, role, kind in [
        (user_id, "Azure Event Hubs Data Sender", "User"),
        (user_id, "Azure Event Hubs Data Receiver", "User"),
        (
            connector["identity"]["principalId"],
            "Azure Event Hubs Data Receiver",
            "ServicePrincipal",
        ),
    ]:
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
    print(json.dumps(Workspace(account).configure()))


if __name__ == "__main__":
    main()
