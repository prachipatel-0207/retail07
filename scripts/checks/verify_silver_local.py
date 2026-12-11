"""Read-only reconciliation of the published Silver model with the isolated source."""

import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from deltalake import DeltaTable

from retail.silver_store import published_path
from retail.sources import connect_source, load_source_config


def read(path, table, columns):
    return DeltaTable(str(path / table)).to_pyarrow_dataset().to_table(columns=columns).to_pylist()


def main():
    root = Path("data").resolve()
    path = published_path(root)
    if path is None:
        raise ValueError("Build Silver first")
    metadata = json.loads((path / "manifest.json").read_text())
    config = load_source_config("conf/source.local.json")
    inventory = read(
        path,
        "inventory_current",
        [
            "location_id",
            "product_id",
            "on_hand_qty",
            "reserved_qty",
            "last_movement_seq",
            "is_deleted",
        ],
    )
    facts = read(
        path,
        "fact_sales",
        [
            "sale_id",
            "line_no",
            "quantity",
            "net_amount_ex_tax",
            "tax_amount",
            "total_amount",
            "channel_sk",
        ],
    )
    with connect_source(config) as source:
        current = {
            (r["location_id"], r["product_id"]): r
            for r in source._rows(
                "SELECT location_id,product_id,on_hand_qty,reserved_qty,last_movement_seq FROM dbo.inventory_balance"
            )
        }
        sales = {
            (line["sale_id"], line["line_no"]): {
                **line,
                "channel": sale["header"]["channel"],
                **{
                    k: Decimal(line[k]) for k in ("net_amount_ex_tax", "tax_amount", "total_amount")
                },
            }
            for sale in source.files.snapshot()["sales"].values()
            for line in sale["lines"]
        }
        moves = source._rows(
            "SELECT location_id,product_id,effective_ts,signed_qty FROM dbo.inventory_movement"
        )
    source_ahead = 0
    for row in inventory:
        key = (row["location_id"], row["product_id"])
        if row["is_deleted"]:
            continue
        assert key in current
        actual = current[key]
        if actual["last_movement_seq"] > row["last_movement_seq"]:
            source_ahead += 1  # Valid asynchronous lag, reported rather than hidden.
            continue
        assert actual["last_movement_seq"] == row["last_movement_seq"]
        assert (
            actual["on_hand_qty"] == row["on_hand_qty"]
            and actual["reserved_qty"] == row["reserved_qty"]
        )
    for row in facts:
        actual = sales[(row["sale_id"], row["line_no"])]
        assert row["quantity"] == actual["quantity"]
        assert all(
            row[field] == actual[field]
            for field in ["net_amount_ex_tax", "tax_amount", "total_amount"]
        )
    known = {(r["sale_id"], r["line_no"]) for r in facts}
    pending = [r for key, r in sales.items() if key not in known]
    assert all(r["channel"] == "STORE" for r in pending), "Online source lines missing from Silver"
    movement_groups = defaultdict(list)
    for row in moves:
        movement_groups[(row["location_id"], row["product_id"])].append(row)
    snapshots = read(
        path,
        "fact_inventory",
        ["location_id", "product_id", "date_sk", "on_hand_qty", "physical_qty"],
    )
    cutoffs = {}
    from datetime import timedelta

    for row in snapshots:
        key = row["date_sk"]
        if key not in cutoffs:
            day = datetime(key // 10000, key // 100 % 100, key % 100)
            cutoffs[key] = day + timedelta(days=1) - timedelta(hours=5, minutes=30)
        expected = sum(
            m["signed_qty"]
            for m in movement_groups[(row["location_id"], row["product_id"])]
            if m["effective_ts"] < cutoffs[key]
        )
        assert expected == row["on_hand_qty"], (
            "Historical closing stock differs from source movement cutoff"
        )
    q = read(
        path,
        "quarantine_records",
        ["quarantine_id", "status", "failed_rule", "original_raw_payload"],
    )
    assert len(q) == len({r["quarantine_id"] for r in q})
    assert all(r["original_raw_payload"] for r in q)
    assert not metadata["quality"].get("inventory_keys_awaiting_balance_cdc", 0)
    report = {
        "generation": path.name,
        "sales_lines": len(facts),
        "sales_net_amount": str(sum((r["net_amount_ex_tax"] for r in facts), Decimal(0))),
        "inventory_keys_reconciled": len(inventory) - source_ahead,
        "source_ahead_keys": source_ahead,
        "daily_inventory_snapshots_verified": len(snapshots),
        "source_offline_lines_awaiting_daily_delivery": len(pending),
        "quarantine_rows_with_original_payload": len(q),
        "all_fact_amounts_match_sql_source": True,
        "historical_stock_rebuilt_from_movements": True,
        "source_database": config["database"],
        "local_only": True,
        "azure_deployed": False,
    }
    (root / "state/silver-verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
