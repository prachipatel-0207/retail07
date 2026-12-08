"""Compare native Spark audit reports with uploaded source counts and SQL stock."""

import hashlib
import json
from pathlib import Path

from retail.bronze import REFERENCE_TABLES
from retail.databricks_deploy import Workspace
from retail.sources import connect_source, load_source_config, wire_value
from retail.trial_cloud import protected_trial, read_json


def main():
    root = Path(__file__).resolve().parents[2]
    account = read_json(root / "conf/azure.dev.json")
    guard = protected_trial(account)
    workspace = Workspace(account)
    status = workspace.status()
    assert status["state"].get("result_state") == "SUCCESS", "Wait for the current run to succeed"
    reports = workspace.reports()
    assert {"files-cdc", "stream-batch"} <= set(reports), "Both ingestion phases must finish"
    final = reports.get("migrate-references-batch", reports["stream-batch"])
    old_expected = read_json(root / "data/state/trial-cloud-verification.json")
    expected = dict(old_expected["source_row_counts"])
    if not set(REFERENCE_TABLES) & set(final["table_row_counts"]):
        expected["batch"] -= sum(
            old_expected["table_row_counts"].get(t, 0) for t in REFERENCE_TABLES
        )
    for source in ("api", "batch", "cdc"):
        assert final["source_row_counts"][source] == expected[source], source
    assert final["source_row_counts"]["stream"] >= 8
    assert final["duplicate_ingest_ids"] == 0
    assert {3, 4} <= set(final["native_cdc_operations"])
    replay_before = read_json(root / "data/state/databricks/replay-before.json")
    if replay_before:
        relevant = {
            k: v
            for k, v in replay_before["table_row_counts"].items()
            if k in final["table_row_counts"]
        }
        assert final["table_row_counts"] == relevant, "Replay changed transactional row counts"
    before = read_json(root / "data/state/databricks/sql-before.json")
    with connect_source(load_source_config(root / "conf/source.local.json")) as sql:
        inventory = sql._rows("SELECT * FROM dbo.inventory_balance ORDER BY location_id,product_id")
        body = json.dumps(wire_value(inventory), sort_keys=True, separators=(",", ":")).encode()
        assert hashlib.sha256(body).hexdigest() == before["sha256"], "SQL stock changed"
        samples = final.get("sample_online_event_ids", [])
        assert len(samples) >= 8, "Expected raw JSON event IDs from the native Kafka stream"
        assert final["online_parse_errors"] == 0
        for event_id in samples:
            assert (
                sql._rows(
                    "SELECT COUNT(*) AS n FROM dbo.event_outbox WHERE event_id=? AND published_at IS NOT NULL",
                    event_id,
                )[0]["n"]
                == 1
            ), event_id
    result = {
        "trial": guard,
        "workspace": account["databricks_workspace_name"],
        "catalog": account["catalog"],
        "job_run_id": status["run_id"],
        "job_run_url": status["url"],
        "source_row_counts": final["source_row_counts"],
        "table_row_counts": final["table_row_counts"],
        "duplicate_ingest_ids": 0,
        "native_cdc_operations": final["native_cdc_operations"],
        "sql_inventory_rows": len(inventory),
        "sql_inventory_unchanged": True,
        "processing_location": "AZURE_DATABRICKS_SERVERLESS",
        "replay_row_counts_unchanged": bool(replay_before),
        "stream_event_ids_match_sql_outbox": True,
    }
    output = root / "data/state/databricks/verification.json"
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
