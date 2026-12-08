"""Executable acceptance checks on the dedicated SQL source; repeat IDs are idempotent."""

import json
import sys
import time
from datetime import datetime
from pathlib import Path

from retail.business import RetailBusiness
from retail.cdc_pipeline import bootstrap, poll
from retail.delivery import verify
from retail.pipeline_cli import related_export
from retail.source_delivery import export_store_batch, preview_online
from retail.sources import connect_source, load_source_config
from retail.validation import ContractError


def main():
    root = Path("generated/bronze-acceptance-v1")
    root.mkdir(parents=True, exist_ok=True)
    cfg = load_source_config("archive/pre-isolation-20261123-v1/source.local.json")
    if (root / "sql-report.json").exists():
        previous = json.loads((root / "sql-report.json").read_text())
        for folder in previous["cdc_deliveries"]:
            verify(folder)
        print(
            json.dumps(
                {"status": "PREVIOUS_ACCEPTANCE_ARCHIVES_VERIFIED", "report": previous}, indent=2
            )
        )
        return
    checks = []
    with connect_source(cfg) as source:
        b = RetailBusiness(source, cfg)
        b.setup()
        b.load_seed("generated/reference-cached-v1")
        bootstrap(source, cfg, root / "cdc-bootstrap", root / "cdc-state.json")
        products = [
            r["product_id"]
            for r in source._rows(
                "SELECT TOP(3) product_id FROM dbo.product WHERE is_active=1 ORDER BY product_id;"
            )
        ]
        a, c, d = products

        def stock(location, product):
            return source._rows(
                "SELECT on_hand_qty FROM dbo.inventory_balance WHERE location_id=? AND product_id=?;",
                location,
                product,
            )[0]["on_hand_qty"]

        store = b.purchase(
            "acceptance-store-v1",
            "STORE",
            "STR-001",
            [{"product_id": a, "quantity": 2}, {"product_id": c, "quantity": 1}],
            datetime(2026, 11, 2, 10),
            "C-000002",
        )
        before = stock("STR-001", a)
        assert (
            b.purchase(
                "acceptance-store-v1",
                "STORE",
                "STR-001",
                [{"product_id": a, "quantity": 2}, {"product_id": c, "quantity": 1}],
                datetime(2026, 11, 2, 10),
                "C-000002",
            )
            == store
        )
        assert stock("STR-001", a) == before
        checks.append("Purchase retry does not change stock/points twice")
        try:
            b.purchase(
                "acceptance-failed-v1",
                "STORE",
                "STR-001",
                [{"product_id": a, "quantity": 1}, {"product_id": c, "quantity": 100000}],
                datetime(2026, 11, 2, 10, 1),
            )
            raise AssertionError("Oversell accepted")
        except ContractError:
            assert stock("STR-001", a) == before
        checks.append("Whole purchase rolls back when a later line oversells")
        online = b.purchase(
            "acceptance-online-v1",
            "ONLINE",
            "WH-001",
            [{"product_id": a, "quantity": 2}, {"product_id": c, "quantity": 2}],
            datetime(2026, 11, 2, 10, 2),
            "C-000002",
        )
        b.return_sale(
            "acceptance-return-v1", store["sale_id"], 1, 1, "STR-002", datetime(2026, 11, 2, 11)
        )
        assert stock("STR-001", a) == 98 and stock("STR-002", a) == 101
        checks.append("Cross-store sellable return restores receiving stock only")
        b.return_sale(
            "acceptance-damaged-v1",
            online["sale_id"],
            2,
            1,
            "STR-002",
            datetime(2026, 11, 2, 11, 1),
            "DAMAGED",
        )
        assert stock("STR-002", c) == 100
        try:
            b.return_sale(
                "acceptance-excess-return-v1",
                store["sale_id"],
                1,
                999,
                "STR-002",
                datetime(2026, 11, 2, 11, 2),
            )
            raise AssertionError("Excess return accepted")
        except ContractError:
            pass
        checks.append("Damaged return does not restore stock; excess returns fail")
        b.purchase(
            "acceptance-deplete-v1",
            "ONLINE",
            "WH-001",
            [{"product_id": d, "quantity": 92}],
            datetime(2026, 11, 2, 12),
            "C-000002",
        )
        orders = b.replenish("acceptance-order-v1", datetime(2026, 11, 2, 12, 1))
        assert len(orders["orders_created"]) == 1
        assert not b.replenish("acceptance-order-again-v1", datetime(2026, 11, 2, 12, 2))[
            "orders_created"
        ]
        assert not b.receive_due("acceptance-before-lead-v1", datetime(2026, 11, 2, 13))["receipts"]
        assert (
            len(b.receive_due("acceptance-receipt-v1", datetime(2026, 11, 2, 15))["receipts"]) == 1
        )
        assert stock("WH-001", d) == 100
        checks.append("10% threshold, outstanding-order deduplication and receipt lead time")
        b.count(
            "acceptance-count-v1",
            datetime(2026, 11, 2, 18),
            [{"location_id": "STR-001", "product_id": a, "quantity": 3}],
        )
        discrepancy = source._rows(
            "SELECT b.on_hand_qty-p.physical_qty AS loss FROM dbo.inventory_balance b JOIN deployment.physical_state p ON p.location_id=b.location_id AND p.product_id=b.product_id WHERE b.location_id='STR-001' AND b.product_id=?;",
            a,
        )[0]["loss"]
        assert discrepancy == 3
        ledger = source._rows(
            "SELECT m.membership_id FROM dbo.loyalty_membership m LEFT JOIN dbo.loyalty_ledger l ON l.membership_id=m.membership_id GROUP BY m.membership_id,m.points_balance HAVING m.points_balance<>COALESCE(SUM(l.points_delta),0);"
        )
        assert not ledger
        assert not source._rows(
            "SELECT b.location_id FROM dbo.inventory_balance b JOIN (SELECT location_id,product_id,SUM(signed_qty) qty FROM dbo.inventory_movement GROUP BY location_id,product_id) m ON m.location_id=b.location_id AND m.product_id=b.product_id WHERE b.on_hand_qty<>m.qty;"
        )
        checks.append("Physical loss is measured separately; stock and points reconcile to ledgers")
        # Native I/U/D on an inactive probe key, all in the dedicated source database.
        with b.transaction():
            if not source._rows("SELECT product_id FROM dbo.product WHERE product_id='CDC-PROBE';"):
                b.insert(
                    "product",
                    {
                        "product_id": "CDC-PROBE",
                        "sku": "CDC-PROBE",
                        "barcode": None,
                        "product_name": "CDC integration probe",
                        "brand": None,
                        "category": "TEST",
                        "unit_of_measure": "EA",
                        "list_price": 1,
                        "unit_cost": 1,
                        "currency": "INR",
                        "is_active": False,
                        "updated_at": datetime(2026, 11, 2, 19),
                    },
                )
                b.insert(
                    "location",
                    {
                        "location_id": "CDC-PROBE-LOC",
                        "location_code": "CDC-PROBE-LOC",
                        "location_name": "Inactive CDC probe",
                        "location_type": "WAREHOUSE",
                        "region": "TEST",
                        "time_zone": "Asia/Kolkata",
                        "open_date": "2024-01-01",
                        "close_date": None,
                        "is_active": False,
                        "updated_at": datetime(2026, 11, 2, 19),
                    },
                )
                source.connection.execute(
                    "INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES('CDC-PROBE-LOC','CDC-PROBE',10,0,1,0,SYSUTCDATETIME()); UPDATE dbo.inventory_balance SET on_hand_qty=0 WHERE product_id='CDC-PROBE'; DELETE dbo.inventory_balance WHERE product_id='CDC-PROBE';"
                )
        # Wait on a real capture fence so source changes are not mistaken for captured data.
        fence = "acceptance-after-v1"
        if not source._rows("SELECT fence_id FROM deployment.cdc_fence WHERE fence_id=?;", fence):
            source.connection.execute(
                "INSERT deployment.cdc_fence VALUES(?,SYSUTCDATETIME());", fence
            )
        source.connection.commit()
        for _ in range(45):
            captured = source._rows(
                "SELECT TOP(1) __$start_lsn lsn FROM cdc.deployment_cdc_fence_CT WHERE fence_id=?;",
                fence,
            )
            source.connection.commit()
            if captured:
                break
            time.sleep(1)
        assert captured, "CDC capture did not reach the test boundary"
        result = poll(source, cfg, root / "cdc-increments", root / "cdc-state.json")
        deliveries = result.get("deliveries", [])
        for folder in deliveries:
            verify(folder)
        records = [
            json.loads(line)
            for folder in deliveries
            for line in (Path(folder) / "inventory_cdc_changes.ndjson").read_text().splitlines()
        ]
        operations = {
            r["raw_payload"]["__$operation"]
            for r in records
            if r["raw_payload"].get("product_id") == "CDC-PROBE"
        }
        assert operations == {1, 2, 3, 4}, operations
        checks.append("Real SQL native CDC captured INSERT, UPDATE before/after and DELETE")
        for name, fn in [
            (
                "store-batch",
                lambda: export_store_batch(source, cfg, "2026-11-02", root / "store-batch"),
            ),
            ("online-preview", lambda: preview_online(source, cfg, 100, root / "online-preview")),
            ("related", lambda: related_export(source, root / "related")),
        ]:
            if not (root / name).exists():
                fn()
            verify(root / name)
        assert (
            source._rows("SELECT COUNT(*) n FROM dbo.event_outbox WHERE published_at IS NOT NULL;")[
                0
            ]["n"]
            == 0
        )
    report = {
        "checks": checks,
        "count": len(checks),
        "native_cdc_operations": sorted(operations),
        "cdc_deliveries": deliveries,
        "azure_events_sent": 0,
    }
    (root / "sql-report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"SQL ACCEPTANCE FAILED: {error}", file=sys.stderr)
        raise
