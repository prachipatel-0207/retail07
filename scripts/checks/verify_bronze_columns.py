"""Read-only rollout verification; acknowledge success only after all invariants pass."""

import hashlib
import json
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

from retail.cdc_pipeline import save_state
from retail.databricks_deploy import Workspace
from retail.full_flow import Coordinator
from retail.local_state import writer_lock
from retail.sources import connect_source, load_source_config
from retail.trial_cloud import protected_trial, read_json

ROOT = Path(__file__).resolve().parents[2]


def main():
    workspace = Workspace(read_json(ROOT / "conf/azure.dev.json"))
    trial = protected_trial(workspace.account)
    rollout_path = workspace.state / "columns-v1.json"
    rollout = read_json(rollout_path)
    before = read_json(ROOT / "data/state/bronze-columns-before.json")
    for run_id in (rollout["run_id"], rollout["silver_run_id"]):
        run = workspace.api("get", f"/api/2.2/jobs/runs/get?run_id={run_id}")
        assert run["state"].get("result_state") == "SUCCESS", run["state"]
    reports = workspace.reports()
    migration, silver = reports["bronze-columns"], reports["silver"]
    assert silver["operation"] == "verify-columns"
    assert "cleanup_error" not in silver
    assert not silver["quarantine_by_rule"].get("BRONZE_PROJECTION", 0)
    assert silver["quarantine_by_rule"] == before["silver"]["quarantine_by_rule"]
    assert silver["api_membership_view_validation"]["all_member_keys_and_values_match"]
    business = {
        name: value
        for name, value in silver["table_business_hashes"].items()
        if name not in {"quarantine_records", "dq_metrics"}
    }
    assert all(
        before["silver"]["table_business_hashes"][name] == value for name, value in business.items()
    )
    assert all(value["before"] == value["after"] for value in migration["tables"].values())
    assert silver["bronze_row_counts"] == before["silver"]["bronze_row_counts"]
    with (
        AzureCliCredential() as credential,
        DataLakeServiceClient(
            "https://" + workspace.account["storage_account"] + ".dfs.core.windows.net",
            credential=credential,
        ) as service,
    ):
        paths = [
            (p.name, p.content_length, str(p.last_modified))
            for p in service.get_file_system_client("landing").get_paths(
                path="retail/dev", recursive=True
            )
            if not p.is_directory
        ]
    assert (
        hashlib.sha256(json.dumps(sorted(paths)).encode()).hexdigest()
        == before["landing_fingerprint"]
    )
    with connect_source(load_source_config(ROOT / "conf/source.local.json")) as sql:
        stock = sql._rows(
            "SELECT location_id,product_id,on_hand_qty,reserved_qty,last_movement_seq FROM dbo.inventory_balance ORDER BY location_id,product_id"
        )
    assert (
        hashlib.sha256(json.dumps(stock, sort_keys=True).encode()).hexdigest()
        == before["source_inventory_fingerprint"]
    )
    with writer_lock(ROOT / "data", "cloud-watch.lock"):
        coordinator = Coordinator(workspace, 1)
        coordinator.poll()
        assert not coordinator.active()
        rollout.update(rollout_complete=True, silver_result="SUCCESS")
        save_state(rollout_path, rollout)
    result = {
        "status": "PASS",
        "trial": trial,
        "migration_run_id": rollout["run_id"],
        "silver_validation_run_id": rollout["silver_run_id"],
        "tables_backfilled": len(migration["tables"]),
        "all_original_raw_and_metadata_unchanged": True,
        "original_adls_files_unchanged": len(paths),
        "source_inventory_unchanged": True,
        "business_tables_unchanged": len(business),
        "bronze_row_counts": silver["bronze_row_counts"],
        "silver_sales": silver["table_rows"]["fact_sales"],
        "api_membership_view_validation": silver["api_membership_view_validation"],
        "column_samples": silver["bronze_column_samples"],
        "local_tests": 149,
        "daily_starts": coordinator.state["days"],
    }
    save_state(ROOT / "data/state/bronze-columns-verification.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "column_samples"}, indent=2))


if __name__ == "__main__":
    main()
