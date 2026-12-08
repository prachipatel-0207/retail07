"""Acceptance checks for the cloud-sourced local Bronze dataset; SQL reads only."""

import hashlib
import json
from pathlib import Path

from deltalake import DeltaTable

from retail.bronze import delivery_records, write_local_delta
from retail.local_state import writer_lock
from retail.sources import connect_source, load_source_config, wire_value
from retail.trial_cloud import protected_trial, read_json, stream_groups, topic_name


def main():
    root = Path(__file__).resolve().parents[2]
    cloud = root / "data/cloud-dev"
    account = read_json(root / "conf/azure.dev.json")
    source = load_source_config(root / "conf/source.local.json")
    guard = protected_trial(account)
    before = read_json(root / "data/state/trial-cloud-before.json")
    if not before:
        raise RuntimeError("Missing before-test inventory snapshot")
    with writer_lock(cloud):
        counts, source_counts, operations, event_ids = {}, {}, set(), set()
        for path in sorted((cloud / "bronze").glob("*")):
            if not (path / "_delta_log").exists():
                continue
            table = DeltaTable(str(path))
            counts[path.name] = table.to_pyarrow_dataset().count_rows()
            rows = (
                table.to_pyarrow_dataset()
                .to_table(columns=["_source_type", "raw_payload"])
                .to_pylist()
            )
            for row in rows:
                source_counts[row["_source_type"]] = source_counts.get(row["_source_type"], 0) + 1
                if path.name in {"inventory_balance_cdc", "inventory_movement_cdc"}:
                    body = json.loads(row["raw_payload"])
                    if body.get("record_kind") == "CHANGE":
                        operations.add(body["raw_payload"]["__$operation"])
                elif path.name == "online_sale_events":
                    event_ids.add(json.loads(row["raw_payload"])["event_id"])
        assert set(source_counts) == {"api", "batch", "stream", "cdc"}, source_counts
        assert {3, 4} <= operations, operations
        assert len(event_ids) >= 8, event_ids
        with connect_source(source) as sql:
            inventory = sql._rows(
                "SELECT * FROM dbo.inventory_balance ORDER BY location_id,product_id"
            )
            payload = json.dumps(wire_value(inventory), sort_keys=True, separators=(",", ":"))
            inventory_hash = hashlib.sha256(payload.encode()).hexdigest()
            assert inventory_hash == before["inventory_sha256"], "Transport changed SQL stock"
            for event_id in event_ids:
                assert (
                    sql._rows(
                        "SELECT COUNT(*) AS n FROM dbo.event_outbox WHERE event_id=? AND published_at IS NOT NULL",
                        event_id,
                    )[0]["n"]
                    == 1
                ), event_id
        replay_inserted = 0
        for remote in read_json(cloud / "state/ingested.json", {}):
            _, _, kind, _, digest = remote.split("/")
            folder = cloud / "landing" / kind / "ready" / digest
            groups = (
                stream_groups(folder, account["source_epoch"], topic_name(account))
                if kind == "stream"
                else delivery_records(folder, kind, account["source_epoch"])
            )
            replay_inserted += sum(write_local_delta(cloud / "bronze", groups).values())
        assert replay_inserted == 0, replay_inserted
        report = {
            "trial": guard,
            "source_row_counts": source_counts,
            "table_row_counts": counts,
            "native_cdc_operations": sorted(operations),
            "captured_online_event_ids": len(event_ids),
            "sql_inventory_rows": len(inventory),
            "sql_inventory_unchanged": True,
            "replay_inserted_rows": replay_inserted,
            "processing_location": "LOCAL_DELTA_FROM_ADLS_NOT_DATABRICKS",
        }
        output = root / "data/state/trial-cloud-verification.json"
        output.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
