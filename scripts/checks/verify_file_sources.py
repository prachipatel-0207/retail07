"""Local integration acceptance for Python/file sources and genuine SQL inventory CDC."""

import argparse
import json
import uuid

from retail.cdc_pipeline import recover_retention_gap, save_state
from retail.environments import PROJECT, data_root, load_account, source_path, workflow
from retail.local_runtime import Runtime
from retail.local_state import writer_lock
from retail.source_migration import inventory_hash
from retail.sources import connect_source, load_source_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", choices=["dev", "qa"], required=True)
    parser.add_argument("--new-test", action="store_true")
    args = parser.parse_args()
    account = load_account(args.environment)
    root = data_root(PROJECT, account)
    config = load_source_config(source_path(PROJECT, account))
    with writer_lock(root, "cloud-watch.lock"):
        with connect_source(config) as source:
            recovery = recover_retention_gap(source, config, root)
        runtime = Runtime(
            root,
            config,
            workflow(PROJECT, account),
            json.loads((PROJECT / "conf/scheduler.local.json").read_text()),
        )
        previous = root / "state/source-refactor-verification.json"
        test_id = (
            json.loads(previous.read_text())["test"]["test_id"]
            if previous.exists() and not args.new_test
            else uuid.uuid4().hex
        )
        result = runtime.test_sources(test_id)
        from deltalake import DeltaTable

        local = {
            name: DeltaTable(str(root / "bronze" / name)).to_pyarrow_table().to_pylist()
            for name in (
                "store_sale_lines",
                "online_sale_events",
                "api_customer_membership",
                "inventory_balance_cdc",
                "inventory_movement_cdc",
            )
        }
        checks = {
            "api": bool(local["api_customer_membership"]),
            "generation_complete": result["status"] == "COMPLETE",
        }
        with connect_source(config) as source:
            for channel, table in [
                ("offline", "store_sale_lines"),
                ("online", "online_sale_events"),
            ]:
                sale_id = result["sales"][channel]["sale_id"]
                wanted = len(result["plans"][channel]["lines"])
                raw = [
                    r
                    for r in local[table]
                    if json.loads(r["raw_payload"]).get("sale_id") == sale_id
                ]
                moves = [
                    r
                    for r in local["inventory_movement_cdc"]
                    if json.loads(r["raw_payload"]).get("raw_payload", {}).get("sale_id") == sale_id
                ]
                checks[channel + "_bronze"] = len(raw) == wanted
                checks[channel + "_cdc"] = len(moves) == wanted
            operations = {
                json.loads(r["raw_payload"]).get("raw_payload", {}).get("__$operation")
                for r in local["inventory_balance_cdc"]
            }
            checks["cdc_before_after"] = {3, 4} <= operations
            # Replay the exact source test: stock and file state must not change.
            before = inventory_hash(source)
        again = runtime.test_sources(result["test_id"])
        with connect_source(config) as source:
            after = inventory_hash(source)
            request = result["plans"]["online"]["request_id"]
            import hashlib

            receipt = json.loads(
                (
                    source.files.root
                    / "journal"
                    / (hashlib.sha256(request.encode()).hexdigest() + ".json")
                ).read_text()
            )
            source.apply_inventory(request, receipt["request_hash"], receipt["commands"])
            checks["sql_command_retry_preserves_inventory"] = after == inventory_hash(source)
        checks["retry_preserves_inventory"] = before == after
        checks["same_test_id"] = again["test_id"] == result["test_id"]
        proof = {
            "status": "PASS" if all(checks.values()) else "FAIL",
            "identity": {k: config[k] for k in ("database", "source_system", "source_epoch")},
            "checks": checks,
            "inventory": after,
            "test": result,
            "cdc_recovery": recovery,
        }
        save_state(root / "state/source-refactor-verification.json", proof)
        print(
            json.dumps(
                {"status": proof["status"], "checks": checks, "sales": result["sales"]}, indent=2
            )
        )
        if proof["status"] != "PASS":
            raise SystemExit(1)


if __name__ == "__main__":
    main()
