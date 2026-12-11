"""Export the old source to files, preserve inventory CDC, and retire reviewed tables."""

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from retail.environments import PROJECT, data_root, load_account, source_path
from retail.file_source import FileStore, atomic_json, canonical
from retail.local_state import writer_lock
from retail.source_delivery import sale_event
from retail.sources import connect_source, load_source_config, wire_value
from retail.validation import ContractError

MASTERS = {
    "products": "product",
    "locations": "location",
    "customers": "customer",
    "memberships": "loyalty_membership",
    "suppliers": "supplier",
    "promotions": "promotion",
    "promotion_products": "promotion_product",
    "inventory_policies": "inventory_policy",
}
RETIRED = set(MASTERS.values()) | {
    "sale_header",
    "sale_line",
    "event_outbox",
    "loyalty_ledger",
    "return_header",
    "return_line",
    "replenishment_order",
    "replenishment_order_line",
    "goods_receipt",
    "goods_receipt_line",
    "physical_count",
}
SUPPORT = {"request_log", "physical_state", "sale_line_snapshot", "local_outbox_delivery"}


def inventory_hash(source):
    result = {}
    for table, order in [
        ("inventory_balance", "location_id,product_id"),
        ("inventory_movement", "movement_id"),
    ]:
        rows = [wire_value(r) for r in source._rows(f"SELECT * FROM dbo.{table} ORDER BY {order}")]
        result[table] = {
            "rows": len(rows),
            "sha256": hashlib.sha256(canonical(rows).encode()).hexdigest(),
        }
    source.connection.commit()
    return result


def prepare(config, root):
    files = FileStore(config)
    receipt = files.root / "migration.json"
    if receipt.exists():
        files.read()
        return json.loads(receipt.read_text())
    with connect_source(config) as source:
        source.connection.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
        source.connection.execute(
            """DECLARE @r int; EXEC @r=sys.sp_getapplock @Resource='RetailPS07-source-writer',@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=10000; IF @r<0 THROW 51000,'Source is busy.',1;"""
        )
        tables = source._rows(
            "SELECT s.name schema_name,t.name table_name FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name IN ('dbo','deployment') ORDER BY s.name,t.name"
        )
        backup = {
            r["schema_name"] + "." + r["table_name"]: [
                wire_value(x)
                for x in source._rows(f"SELECT * FROM [{r['schema_name']}].[{r['table_name']}]")
            ]
            for r in tables
        }
        source.connection.commit()
        before = inventory_hash(source)
        archive = files.root / "migration-backup"
        archive.mkdir(parents=True, exist_ok=False)
        for name, rows in backup.items():
            atomic_json(archive / (name + ".json"), rows)
        # Store exact schema recreation sources with the row archive.
        for path in (PROJECT / "source_sql").glob("*.sql"):
            (archive / path.name).write_bytes(path.read_bytes())
        seed = backup["deployment.source_dataset"][0]
        products = {p["product_id"]: p for p in backup["dbo.product"]}
        frozen = {
            (r["sale_id"], r["line_no"]): json.loads(r["payload_json"])
            for r in backup.get("deployment.sale_line_snapshot", [])
        }
        sales = {
            h["sale_id"]: {"header": h, "lines": [], "snapshots": []}
            for h in backup["dbo.sale_header"]
        }
        for line in sorted(backup["dbo.sale_line"], key=lambda r: (r["sale_id"], r["line_no"])):
            sale = sales[line["sale_id"]]
            h = sale["header"]
            sale["lines"].append(line)
            body = frozen.get((line["sale_id"], line["line_no"]))
            if body is None:
                body = sale_event(
                    {
                        **line,
                        "sale_line_count": h["line_count"],
                        "channel": h["channel"],
                        "selling_location_id": h["selling_location_id"],
                        "customer_id": h["customer_id"],
                        "sku": products[line["product_id"]]["sku"],
                        "currency": h["currency"],
                        "sale_ts": h["sale_ts"],
                        "business_date": h["business_date"],
                        "status": h["status"],
                    },
                    config,
                )
            sale["snapshots"].append(body)
        returns = []
        rh = {r["return_id"]: r for r in backup["dbo.return_header"]}
        for line in backup["dbo.return_line"]:
            returns.append(
                {**line, **{k: v for k, v in rh[line["return_id"]].items() if k != "return_id"}}
            )
        headers = {o["order_id"]: o for o in backup["dbo.replenishment_order"]}
        orders = []
        for line in backup["dbo.replenishment_order_line"]:
            h = headers[line["order_id"]]
            orders.append(
                {
                    "order_id": h["order_id"],
                    "supplier_id": h["supplier_id"],
                    "location_id": h["destination_location_id"],
                    "product_id": line["product_id"],
                    "quantity": line["ordered_qty"] - line["received_qty"] - line["cancelled_qty"],
                    "expected_at": h["expected_at"],
                    "status": h["status"],
                }
            )
        outbox = {r["event_id"]: {**r, "channel": "ONLINE"} for r in backup["dbo.event_outbox"]}
        local = {}
        for r in backup.get("deployment.local_outbox_delivery", []):
            local.setdefault(r["broker_id"], {})[r["event_id"]] = r["message_offset"]
        state = {
            "identity": files.identity,
            "seed_digest": seed["seed_digest"],
            "version": 0,
            "masters": {k: backup["dbo." + v] for k, v in MASTERS.items()},
            "sales": sales,
            "outbox": outbox,
            "loyalty_ledger": backup["dbo.loyalty_ledger"],
            "returns": returns,
            "orders": orders,
            "counts": backup["dbo.physical_count"],
            "physical": {
                r["location_id"] + "|" + r["product_id"]: r["physical_qty"]
                for r in backup["deployment.physical_state"]
            },
            "requests": {
                r["request_id"]: {"hash": r["request_hash"], "result": json.loads(r["result_json"])}
                for r in backup.get("deployment.request_log", [])
            },
            "local_receipts": local,
        }
        if len(state["physical"]) != before["inventory_balance"]["rows"]:
            raise ContractError("Physical-state keys differ from inventory; refusing migration")
        files.initialize(state)
        persisted = files.read()
        if (
            hashlib.sha256(canonical(persisted).encode()).hexdigest()
            != hashlib.sha256(canonical(state).encode()).hexdigest()
        ):
            raise ContractError("File state differs from exported source")
        source.setup_inventory_requests()
        # Remove only outbound inventory FKs to the now-file-owned source. Keep every business row until acceptance.
        for r in source._rows(
            "SELECT fk.name FROM sys.foreign_keys fk WHERE fk.parent_object_id IN (OBJECT_ID('dbo.inventory_balance'),OBJECT_ID('dbo.inventory_movement'))"
        ):
            name = r["name"].replace("]", "]]")
            parent = source._rows(
                "SELECT OBJECT_SCHEMA_NAME(parent_object_id) s,OBJECT_NAME(parent_object_id) t FROM sys.foreign_keys WHERE name=?",
                r["name"],
            )[0]
            source.connection.execute(
                f"ALTER TABLE [{parent['s']}].[{parent['t']}] DROP CONSTRAINT [{name}]"
            )
        source.connection.commit()
        after = inventory_hash(source)
        if before != after:
            raise ContractError("Inventory changed during source migration")
        result = {
            "status": "PREPARED",
            "identity": files.identity,
            "inventory_before": before,
            "inventory_after": after,
            "backup": str(archive),
            "backup_hashes": {
                p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir()
            },
            "sales": len(sales),
            "source_tables_exported": len(backup),
        }
        atomic_json(receipt, result)
        return result


def cleanup(config, root):
    files = FileStore(config)
    receipt = json.loads((files.root / "migration.json").read_text())
    proof = json.loads((root / "state/source-refactor-verification.json").read_text())
    if proof.get("status") != "PASS" or proof.get("identity") != files.identity:
        raise ContractError(
            "Matching four-source local verification is required before SQL cleanup"
        )
    for name, digest in receipt["backup_hashes"].items():
        if hashlib.sha256((Path(receipt["backup"]) / name).read_bytes()).hexdigest() != digest:
            raise ContractError("Source archive verification failed")
    with files.lock(), connect_source(config) as source:
        files.recover(source)
        before = inventory_hash(source)
        if before != proof["inventory"]:
            raise ContractError(
                "Inventory changed after local verification; verify again before cleanup"
            )
        objects = source._rows(
            "SELECT s.name s,t.name t FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name IN ('dbo','deployment')"
        )
        removable = {("dbo", t) for t in RETIRED} | {("deployment", t) for t in SUPPORT}
        fks = source._rows(
            "SELECT fk.name,OBJECT_SCHEMA_NAME(fk.parent_object_id) ps,OBJECT_NAME(fk.parent_object_id) pt,OBJECT_SCHEMA_NAME(fk.referenced_object_id) rs,OBJECT_NAME(fk.referenced_object_id) rt FROM sys.foreign_keys fk"
        )
        source.connection.execute("IF @@TRANCOUNT=0 BEGIN TRANSACTION;")
        try:
            for fk in fks:
                if (fk["ps"], fk["pt"]) in removable or (fk["rs"], fk["rt"]) in removable:
                    if (fk["ps"], fk["pt"]) not in removable and fk["pt"] not in {
                        "inventory_balance",
                        "inventory_movement",
                    }:
                        raise ContractError("An unreviewed table depends on a retired source table")
                    source.connection.execute(
                        f"ALTER TABLE [{fk['ps']}].[{fk['pt']}] DROP CONSTRAINT [{fk['name'].replace(']', ']]')}]"
                    )
            dropped = []
            for obj in objects:
                if (obj["s"], obj["t"]) in removable:
                    source.connection.execute(f"DROP TABLE [{obj['s']}].[{obj['t']}]")
                    dropped.append(obj["s"] + "." + obj["t"])
            source.connection.execute(
                "IF NOT EXISTS(SELECT 1 FROM deployment.schema_migrations WHERE version='005_inventory_only') INSERT deployment.schema_migrations(version,description) VALUES('005_inventory_only','Non-inventory source migrated to verified environment-specific JSON files')"
            )
            source.connection.commit()
        except Exception:
            source.connection.rollback()
            raise
        after = inventory_hash(source)
        if before != after:
            raise ContractError("Inventory changed during cleanup")
        result = {
            "status": "COMPLETE",
            "dropped": sorted(dropped),
            "inventory": after,
            "identity": files.identity,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        }
        atomic_json(files.root / "migration-complete.json", result)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "cleanup"])
    parser.add_argument("--environment", choices=["dev", "qa"], required=True)
    args = parser.parse_args()
    account = load_account(args.environment)
    root = data_root(PROJECT, account)
    config = load_source_config(source_path(PROJECT, account))
    with writer_lock(root, "cloud-watch.lock"), writer_lock(root):
        result = (prepare if args.action == "prepare" else cleanup)(config, root)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
