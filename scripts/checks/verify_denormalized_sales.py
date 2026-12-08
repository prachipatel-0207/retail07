"""Create repeatable v2 source examples and check raw preservation locally."""

import json
from pathlib import Path

from deltalake import DeltaTable

from retail.bronze import broker_record, delivery_records, write_local_delta
from retail.business import RetailBusiness
from retail.delivery import publish, verify
from retail.source_delivery import export_store_batch, preview_online
from retail.sources import connect_source, load_source_config


def main():
    root = Path("generated/denormalized-v2")
    root.mkdir(parents=True, exist_ok=True)
    cfg = load_source_config("archive/pre-isolation-20261123-v1/source.local.json")
    with connect_source(cfg) as source:
        business = RetailBusiness(source, cfg)
        business.setup()
        customer = source._rows(
            """SELECT TOP(1) c.customer_id FROM dbo.customer c
            JOIN dbo.loyalty_membership m ON m.customer_id=c.customer_id
            WHERE c.is_active=1 ORDER BY c.customer_id;"""
        )[0]["customer_id"]
        ids = []
        for channel, location in [("STORE", "STR-001"), ("ONLINE", "WH-001")]:
            products = source._rows(
                """SELECT TOP(2) p.product_id FROM dbo.product p
                JOIN dbo.inventory_balance b ON b.product_id=p.product_id
                WHERE p.is_active=1 AND b.location_id=? AND b.on_hand_qty>=2
                ORDER BY p.product_id;""",
                location,
            )
            assert len(products) == 2
            result = business.purchase(
                f"denormalized-v2-demo-{channel.lower()}",
                channel,
                location,
                [{"product_id": p["product_id"], "quantity": 1} for p in products],
                "2026-11-06T10:00:00Z",
                customer,
            )
            ids.append(result["sale_id"])
        if not (root / "store-batch").exists():
            export_store_batch(source, cfg, "2026-11-06", root / "store-batch")
        if not (root / "all-pending-preview").exists():
            preview_online(source, cfg, 1000, root / "all-pending-preview")
        pending = source.pending_online_events(1000)
        online = [json.loads(p["payload_json"]) for p in pending if p["sale_id"] == ids[1]]
        assert len(online) == 2
        if not (root / "online-v2-preview").exists():
            publish(
                root / "online-v2-preview",
                {"online_sale_events": online},
                {
                    "kind": "ONLINE_OUTBOX_PREVIEW",
                    "selected_sale_ids": [ids[1]],
                    "events_sent": 0,
                    "outbox_mutated": False,
                },
            )
        frozen = source._rows(
            """SELECT payload_json FROM deployment.sale_line_snapshot
            WHERE sale_id IN (?,?) ORDER BY sale_id,line_no;""",
            *ids,
        )
        assert len(frozen) == 4
        for snapshot in frozen:
            body = json.loads(snapshot["payload_json"])
            assert body["schema_version"] == 2
            assert body["source_context"]["customer"]["customer_id"] == customer
            assert body["source_context"]["membership"]["customer_id"] == customer
    for folder in ["store-batch", "online-v2-preview", "all-pending-preview"]:
        verify(root / folder)
    batch = [
        json.loads(line)
        for line in (root / "store-batch/store_sale_lines.ndjson")
        .read_text(encoding="utf-8")
        .splitlines()
    ]
    assert len(batch) == 2 and all(r["schema_version"] == 2 for r in batch)
    (root / "sample-store-sale.pretty.json").write_text(
        json.dumps(batch[0], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    (root / "sample-online-sale.pretty.json").write_text(
        json.dumps(online[0], ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    groups = delivery_records(root / "store-batch", "batch", cfg["source_epoch"])
    # These are explicit local broker-offset fixtures, with no cloud sends.
    groups["online_sale_events"] = [
        broker_record(
            json.dumps(body).encode(), "pos-v2-local-fixture", 0, offset, cfg["source_epoch"]
        )
        for offset, body in enumerate(online)
    ]
    first = write_local_delta(root / "delta", groups)
    replay = write_local_delta(root / "delta", groups)
    assert all(count == 0 for count in replay.values())
    for table, expected in [("store_sale_lines", batch), ("online_sale_events", online)]:
        actual = (
            DeltaTable(str(root / "delta" / table))
            .to_pyarrow_table(columns=["raw_payload"])
            .to_pylist()
        )
        assert sorted(
            json.dumps(json.loads(r["raw_payload"]), sort_keys=True) for r in actual
        ) == sorted(json.dumps(r, sort_keys=True) for r in expected)
    report = {
        "source_snapshot_lines": 4,
        "store_lines": len(batch),
        "online_lines_previewed": len(online),
        "cloud_events_sent": 0,
        "first_local_insert_counts": first,
        "replay_insert_counts": replay,
        "checks": "v2 contracts, SQL snapshots, exact raw payload preservation, zero-insert replay",
    }
    (root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
