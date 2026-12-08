"""Read-only acceptance for native Silver objects and replay evidence; starts no compute."""

import argparse
import json
import re
from pathlib import Path
from urllib.parse import urlparse

from retail.cdc_pipeline import save_state
from retail.databricks_deploy import Workspace
from retail.databricks_silver import SPARK_TYPES
from retail.silver import digest, iso
from retail.silver_schema import SCHEMAS
from retail.trial_cloud import protected_trial, read_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--quarantine-baseline", type=Path)
    parser.add_argument("--storage-baseline", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    account = read_json(root / "conf/azure.dev.json")
    guard = protected_trial(account)
    workspace = Workspace(account)
    status = workspace.status()
    assert status["state"].get("result_state") == "SUCCESS", "Wait for the Silver run to finish"
    report = workspace.reports()["silver"]
    assert report["source_epoch"] == account["source_epoch"]
    assert set(report["table_rows"]) == set(SCHEMAS)
    objects = {}
    for schema, kind in [("silver_storage", "MANAGED"), ("silver", "VIEW")]:
        metadata = workspace.api(
            "get",
            "/api/2.1/unity-catalog/tables?catalog_name="
            + account["catalog"]
            + "&schema_name="
            + schema,
        )
        save_state(workspace.state / f"catalog-{schema}.json", metadata)
        tables = {t["name"]: t for t in metadata.get("tables", [])}
        assert set(tables) == set(SCHEMAS), schema
        assert all(
            t["table_type"] == kind and t.get("data_source_format") in {"DELTA", None}
            for t in tables.values()
        ), schema
        for name, fields in SCHEMAS.items():
            expected = [field.split(":")[0] for field in fields.split()]
            if schema == "silver_storage":
                expected = ["_publication_id"] + expected
            assert [c["name"] for c in tables[name]["columns"]] == expected, name
            expected_types = [SPARK_TYPES[field.split(":")[1]].lower() for field in fields.split()]
            if schema == "silver_storage":
                expected_types = ["string"] + expected_types
            assert [c["type_text"].lower() for c in tables[name]["columns"]] == expected_types, name
            if schema == "silver":
                definition = tables[name]["view_definition"]
                assert (
                    f"silver_storage.{name}" in definition
                    and "silver_control.current" in definition
                    and "silver_control.publication_tables" in definition
                )

        objects[schema] = len(tables)
    # Inspect only Delta transaction-log filenames through the existing storage
    # role: this proves reuse without starting a warehouse or reading old files.
    from azure.identity import AzureCliCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    metadata = read_json(workspace.state / "catalog-silver_storage.json")
    versions = {}
    prefix = f"abfss://lakehouse@{account['storage_account']}.dfs.core.windows.net/retail/dev/"
    with AzureCliCredential() as credential:
        with DataLakeServiceClient(
            f"https://{account['storage_account']}.dfs.core.windows.net", credential
        ) as service:
            fs = service.get_file_system_client("lakehouse")
            for table in metadata["tables"]:
                uri = table["storage_location"]
                assert uri.startswith(prefix), "Unexpected storage location"
                directory = urlparse(uri).path.lstrip("/") + "/_delta_log"
                logs = [
                    int(item.name.rsplit("/", 1)[-1][:-5])
                    for item in fs.get_paths(path=directory, recursive=False)
                    if re.fullmatch(r"[0-9]{20}\.json", item.name.rsplit("/", 1)[-1])
                ]
                assert logs, table["name"]
                versions[table["name"]] = max(logs)
    business = set(SCHEMAS) - {"quarantine_records", "quarantine_corrections", "dq_metrics"}
    evidence = {
        "trial": guard,
        "run_id": status["run_id"],
        "run_url": status["url"],
        "publication_id": report["publication_id"],
        "objects": objects,
        "table_rows": report["table_rows"],
        "quarantine_status": report["quarantine_status"],
        "quarantine_attempts": report.get("quarantine_attempts"),
        "quarantine_by_rule": report["quarantine_by_rule"],
        "business_tables_checked": len(business),
        "columns_match_schema": True,
        "storage_delta_versions": versions,
        "tables_reused": report.get("tables_reused", []),
        "tables_written": report.get("tables_written", []),
        "obsolete_live_rows_removed": report.get("obsolete_live_rows_removed", {}),
    }
    if args.baseline:
        baseline = read_json(args.baseline)
        assert report["previous_publication_id"] == baseline["publication_id"]
        assert report["inputs"] == baseline["inputs"], (
            "Inputs changed; this is not an unchanged-input replay"
        )
        for name in business:
            assert report["table_rows"][name] == baseline["table_rows"][name], name
            assert (
                report["table_business_hashes"][name] == baseline["table_business_hashes"][name]
            ), name
        assert (
            report["quarantine_attempts"]["previous_records_loaded"]
            == baseline["table_rows"]["quarantine_records"]
        )
        assert report["quarantine_attempts"]["maximum"] > baseline["quarantine_attempts"]["maximum"]
        assert business <= set(report["tables_reused"]), "Unchanged business data was written again"
        evidence["unchanged_business_tables_not_written"] = True
        evidence["replay_business_hashes_unchanged"] = True
        evidence["quarantine_persisted_and_retried"] = True
    assert not report.get("cleanup_error"), report.get("cleanup_error")
    assert set(report.get("obsolete_live_rows_removed", {})) == set(SCHEMAS)
    evidence["obsolete_storage_live_rows_pruned"] = True
    if args.quarantine_baseline:
        original = read_json(args.quarantine_baseline)
        expected = digest(sorted((r["quarantine_id"], iso(r["first_seen"])) for r in original))
        assert report["quarantine_first_seen_hash"] == expected, "Quarantine first_seen changed"
        evidence["quarantine_first_seen_preserved"] = True
    if args.storage_baseline:
        previous = read_json(args.storage_baseline)["storage_delta_versions"]
        for table in business:
            assert versions[table] == previous[table], (
                f"Unchanged table Delta version advanced: {table}"
            )
        evidence["unchanged_business_delta_versions_preserved"] = True
    save_state(workspace.state / "silver-verification.json", evidence)
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
