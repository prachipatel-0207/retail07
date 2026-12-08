"""Silver business-key, SCD, inventory and quarantine recovery checks."""

import copy
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from retail.bronze import raw_envelope
from retail.reference import generate
from retail.silver import Builder, digest
from retail.silver_store import Quarantine, build_silver, published_path
from retail.source_delivery import sale_event


class SilverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {
            "database": "RetailPS07Simple",
            "source_system": "RETAIL_SQL",
            "source_epoch": "silver-test",
        }
        self.settings = {
            "event_time_mode": "simulation",
            "future_tolerance_seconds": 300,
            "quarantine_sla_days": 7,
            "freshness_warning_seconds": {"api": 900, "batch": 90000, "stream": 120, "cdc": 120},
        }
        self.now = datetime(2026, 11, 10, tzinfo=timezone.utc)
        cfg = {
            "environment": "local",
            "source_epoch": "silver-test",
            "seed": 7,
            "start_at": "2026-11-01T00:00:00.000Z",
            "synthetic_product_count": 3,
            "store_count": 1,
            "warehouse_count": 1,
            "customer_count": 4,
            "target_stock_qty": 100,
            "reorder_fraction": "0.1000",
            "lead_time_minutes": 120,
        }
        path = self.root / "config.json"
        path.write_text(json.dumps(cfg))
        generate(path, self.root / "seed")
        self.seed = {
            p.stem: [json.loads(line) for line in p.read_text().splitlines()]
            for p in (self.root / "seed").glob("*.ndjson")
        }
        self.product = self.seed["products"][0]
        self.location = self.seed["locations"][0]
        self.data = {
            "product_reference": [
                self.record("products", p, str(i)) for i, p in enumerate(self.seed["products"])
            ],
            "location_reference": [
                self.record("locations", p, str(i)) for i, p in enumerate(self.seed["locations"])
            ],
            "customer_reference": [
                self.record("customers", p, str(i)) for i, p in enumerate(self.seed["customers"])
            ],
        }
        (self.root / "state").mkdir()
        (self.root / "state/dataset.json").write_text(json.dumps(self.config))

    def record(self, entity, body, identity, source="batch"):
        return raw_envelope(
            json.dumps(body),
            source,
            "RETAIL_SQL",
            "silver-test",
            "test-batch",
            f"{entity}:{identity}",
            _entity=entity,
        )

    def sale(self, identity="sale", line_no=1, count=1, **changes):
        body = {
            "sale_id": "S1",
            "line_no": line_no,
            "sale_line_count": count,
            "channel": "STORE",
            "selling_location_id": self.location["location_id"],
            "fulfillment_location_id": self.location["location_id"],
            "customer_id": None,
            "product_id": self.product["product_id"],
            "sku": self.product["sku"],
            "quantity": 2,
            "unit_price": "100.00",
            "promotion_id": None,
            "promotion_rule_version": None,
            "gross_amount": "200.00",
            "discount_amount": "0.00",
            "net_amount_ex_tax": "200.00",
            "tax_amount": "10.00",
            "total_amount": "210.00",
            "points_earned": 0,
            "currency": "INR",
            "sale_ts": "2026-11-02T10:00:00.000Z",
            "business_date": "2026-11-02",
            "status": "COMPLETED",
            "revision": 1,
        }
        body.update(changes)
        return self.record("store_sale_lines", sale_event(body, self.config), identity)

    def builder(self, data=None, settings=None, **kwargs):
        b = Builder(self.config, settings or self.settings, now=self.now, **kwargs)
        b.ingest(data or self.data)
        b.finish()
        return b

    def inventory(self):
        key = {
            "location_id": self.location["location_id"],
            "product_id": self.product["product_id"],
        }
        opening = {
            **key,
            "movement_id": "M1",
            "movement_seq": 1,
            "effective_ts": "2026-11-01T00:00:00.000Z",
            "movement_type": "OPENING",
            "signed_qty": 100,
            "unit_cost": "40.0000",
        }
        sale = {
            **opening,
            "movement_id": "M2",
            "movement_seq": 2,
            "effective_ts": "2026-11-02T10:00:00.000Z",
            "movement_type": "SALE_ISSUE",
            "signed_qty": -2,
            "sale_id": "S1",
            "sale_line_no": 1,
        }
        before = {
            **key,
            "on_hand_qty": 100,
            "reserved_qty": 0,
            "unit_cost": "40.0000",
            "last_movement_seq": 1,
            "updated_at": "2026-11-01T00:00:00.000Z",
        }
        after = {
            **before,
            "on_hand_qty": 98,
            "last_movement_seq": 2,
            "updated_at": "2026-11-02T10:00:00.000Z",
        }

        def event(table, raw, identity, op=0):
            body = {
                "record_id": digest(identity),
                "capture_instance": table,
                "record_kind": "SNAPSHOT" if not op else "CHANGE",
                "raw_payload": raw,
            }
            if op:
                body["raw_payload"] = {
                    **raw,
                    "__$start_lsn": "0x00000000000000000020",
                    "__$seqval": "0x00000000000000000001",
                    "__$operation": op,
                }
            else:
                body["snapshot_boundary_lsn"] = "0x00000000000000000010"
            return self.record("inventory_cdc_changes", body, identity, "cdc")

        self.data["inventory_movement_cdc"] = [
            event("dbo_inventory_movement", opening, "open"),
            event("dbo_inventory_movement", sale, "move", 2),
        ]
        self.data["inventory_balance_cdc"] = [
            event("dbo_inventory_balance", before, "snapshot"),
            event("dbo_inventory_balance", before, "before", 3),
            event("dbo_inventory_balance", after, "after", 4),
        ]
        return event, before, after

    def test_sale_replay_deduplicates_and_conflicting_revision_is_blocked(self):
        self.data["store_sale_lines"] = [self.sale("first"), self.sale("retry")]
        b = self.builder()
        self.assertEqual(len(b.out["fact_sales"]), 1)
        self.assertEqual(b.counts["duplicate_sale_observations"], 1)
        altered = self.sale(
            "conflict",
            quantity=3,
            gross_amount="300.00",
            net_amount_ex_tax="300.00",
            tax_amount="15.00",
            total_amount="315.00",
        )
        self.data["store_sale_lines"].append(altered)
        b = self.builder()
        self.assertEqual(b.out["fact_sales"], [])
        self.assertIn("SALE_REVISION_CONFLICT", [r for r, m in b.outcomes.values()])

    def test_complete_basket_waits_for_last_line(self):
        self.data["store_sale_lines"] = [self.sale("one", count=2)]
        b = self.builder()
        self.assertEqual(b.out["fact_sales"], [])
        self.assertIn("INCOMPLETE_BASKET", [r for r, m in b.outcomes.values()])
        second = self.seed["products"][1]
        self.data["store_sale_lines"].append(
            self.sale("two", line_no=2, count=2, product_id=second["product_id"], sku=second["sku"])
        )
        self.assertEqual(len(self.builder().out["fact_sales"]), 2)

    def test_scd2_resolves_event_time_and_name_correction_is_type1(self):
        changed = dict(
            self.product,
            category="NEW",
            product_name="Corrected name",
            updated_at="2026-11-03T00:00:00.000Z",
        )
        self.data["product_reference"].append(self.record("products", changed, "later"))
        self.data["store_sale_lines"] = [
            self.sale("old"),
            self.sale(
                "new", sale_id="S2", sale_ts="2026-11-04T10:00:00.000Z", business_date="2026-11-04"
            ),
        ]
        b = self.builder()
        versions = [
            r for r in b.out["dim_product"] if r["product_id"] == self.product["product_id"]
        ]
        self.assertEqual(len(versions), 2)
        self.assertTrue(all(r["product_name"] == "Corrected name" for r in versions))
        self.assertNotEqual(
            b.out["fact_sales"][0]["product_sk"], b.out["fact_sales"][1]["product_sk"]
        )
        self.assertEqual(versions[0]["effective_to_utc"], versions[1]["effective_from_utc"])

    def test_cdc_out_of_order_replay_and_no_double_stock_deduction(self):
        self.inventory()
        self.data["store_sale_lines"] = [self.sale()]
        self.data["inventory_balance_cdc"].reverse()
        self.data["inventory_balance_cdc"].append(
            copy.deepcopy(self.data["inventory_balance_cdc"][0])
        )
        b = self.builder()
        self.assertEqual(b.out["inventory_current"][0]["on_hand_qty"], 98)
        self.assertEqual(b.out["fact_inventory"][0]["on_hand_qty"], 100)
        self.assertEqual(len(b.out["inventory_history"]), 3)

    def test_later_recovery_snapshot_preserves_old_before_after_images(self):
        event, before, after = self.inventory()
        recovery = event("dbo_inventory_balance", after, "recovery-snapshot")
        payload = json.loads(recovery["raw_payload"])
        payload["snapshot_boundary_lsn"] = "0x00000000000000000030"
        recovery["raw_payload"] = json.dumps(payload)
        self.data["inventory_balance_cdc"].append(recovery)
        result = self.builder()
        self.assertEqual(result.out["inventory_current"][0]["on_hand_qty"], 98)
        self.assertEqual(len(result.out["inventory_history"]), 4)
        self.assertEqual({r["operation"] for r in result.out["inventory_history"]}, {0, 3, 4})

    def test_missing_movement_keeps_last_valid_inventory_until_it_arrives(self):
        self.inventory()
        self.data["inventory_movement_cdc"].pop()
        b = self.builder()
        self.assertEqual(b.out["inventory_current"][0]["on_hand_qty"], 100)
        self.assertIn("STOCK_LEDGER_GAP", [r for r, m in b.outcomes.values()])

    def test_corrupt_movement_cannot_make_inventory_negative(self):
        self.inventory()
        row = self.data["inventory_movement_cdc"][-1]
        body = json.loads(row["raw_payload"])
        body["raw_payload"]["signed_qty"] = -101
        row["raw_payload"] = json.dumps(body)
        result = self.builder()
        self.assertEqual(result.out["inventory_current"][0]["on_hand_qty"], 100)
        self.assertIn("MOVEMENT_NEGATIVE_STOCK", [r for r, m in result.outcomes.values()])

    def test_invalid_operation_and_negative_sale_are_quarantined(self):
        self.inventory()
        bad = self.data["inventory_balance_cdc"][-1]
        body = json.loads(bad["raw_payload"])
        body["raw_payload"]["__$operation"] = 9
        bad["raw_payload"] = json.dumps(body)
        sale = self.sale()
        body = json.loads(sale["raw_payload"])
        body["quantity"] = -1
        sale["raw_payload"] = json.dumps(body)
        self.data["store_sale_lines"] = [sale]
        b = self.builder()
        self.assertFalse(b.out["fact_sales"])
        self.assertIn("CDC_OPERATION", [r for r, m in b.outcomes.values()])

    def publish(self, data=None, now=None, **kwargs):
        with patch(
            "retail.silver_store.read_bronze", return_value=(data or self.data, {"fixture": 0})
        ):
            return build_silver(
                self.root, self.config, self.settings, now=now or self.now, **kwargs
            )

    def test_late_dimension_auto_heals_without_duplicate_fact(self):
        self.data["store_sale_lines"] = [self.sale()]
        product = self.data.pop("product_reference")
        self.publish()
        q = Quarantine(self.root).rows()
        self.assertTrue(any(r["status"] == "PENDING" for r in q.values()))
        self.data["product_reference"] = product
        first = self.publish()
        second = self.publish()
        self.assertEqual(first["table_rows"]["fact_sales"], 1)
        self.assertEqual(
            first["table_business_hashes"]["fact_sales"],
            second["table_business_hashes"]["fact_sales"],
        )
        self.assertTrue(
            any(r["status"] == "REPROCESSED" for r in Quarantine(self.root).rows().values())
        )

    def test_manual_correction_preserves_bronze_and_audits_reprocessing(self):
        body = {
            "http_status": 200,
            "body_text": json.dumps(
                {"status": "success", "product": {"code": "3017620422003", "product_name": ""}}
            ),
        }
        raw = self.record("api_product_responses", body, "api", "api")
        self.data["api_product_responses"] = [raw]
        original = raw["raw_payload"]
        self.publish()
        ledger = Quarantine(self.root)
        uid = next(iter(ledger.rows()))
        fixed = dict(
            body,
            body_text=json.dumps(
                {
                    "status": "success",
                    "product": {
                        "code": "3017620422003",
                        "product_name": "Known synthetic test product",
                    },
                }
            ),
        )
        ledger.correct(uid, fixed, "Synthetic fixture correction with known name")
        report = self.publish()
        self.assertEqual(report["table_rows"]["product_catalog"], 1)
        self.assertEqual(ledger.rows()[uid]["status"], "REPROCESSED")
        self.assertEqual(raw["raw_payload"], original)

    def test_unresolved_records_expire_and_publication_failure_keeps_old_snapshot(self):
        raw = self.sale()
        raw["raw_payload"] = '{"broken":'
        self.data["store_sale_lines"] = [raw]
        self.publish()
        self.publish(now=self.now + timedelta(days=8))
        self.assertEqual(next(iter(Quarantine(self.root).rows().values()))["status"], "REJECTED")
        previous = published_path(self.root)
        with self.assertRaises(RuntimeError):
            self.publish(
                before_publish=lambda path: (_ for _ in ()).throw(
                    RuntimeError("crash before pointer swap")
                )
            )
        self.assertEqual(published_path(self.root), previous)

    def test_typed_sales_money_is_decimal_and_surrogate_fk_is_real(self):
        from deltalake import DeltaTable

        self.data["store_sale_lines"] = [self.sale()]
        self.publish()
        path = published_path(self.root)
        sales = DeltaTable(str(path / "fact_sales")).to_pyarrow_dataset().to_table()
        self.assertEqual(str(sales.schema.field("total_amount").type), "decimal128(18, 2)")
        products = DeltaTable(str(path / "dim_product")).to_pyarrow_dataset().to_table().to_pylist()
        self.assertIn(sales.to_pylist()[0]["product_sk"], {r["product_sk"] for r in products})

    def test_partial_returns_link_to_original_sale_and_over_return_is_blocked(self):
        self.data["store_sale_lines"] = [self.sale()]
        base = {
            "return_id": "R1",
            "line_no": 1,
            "original_sale_id": "S1",
            "original_sale_line_no": 1,
            "quantity": 1,
            "refund_ex_tax": "100.00",
            "tax_refund": "5.00",
            "refund_total": "105.00",
            "disposition": "SELLABLE",
            "points_reversed": 0,
            "revision": 1,
            "customer_id": None,
            "return_location_id": self.location["location_id"],
            "return_channel": "STORE",
            "return_ts": "2026-11-03T10:00:00.000Z",
            "business_date": "2026-11-03",
            "reason_code": "TEST_RETURN",
            "status": "ACCEPTED",
        }
        self.data["return_lines"] = [
            self.record("return_lines", base, "r1"),
            self.record("return_lines", dict(base, return_id="R2"), "r2"),
        ]
        result = self.builder()
        self.assertEqual(len(result.out["fact_returns"]), 2)
        self.assertTrue(
            all(
                r["original_sale_line_sk"] == result.out["fact_sales"][0]["sale_line_sk"]
                for r in result.out["fact_returns"]
            )
        )
        self.data["return_lines"].append(
            self.record("return_lines", dict(base, return_id="R3"), "r3")
        )
        self.assertFalse(self.builder().out["fact_returns"])

    def test_promotion_rule_cannot_change_retroactively_without_version(self):
        entries = [
            self.record("promotions", r, str(i)) for i, r in enumerate(self.seed["promotions"])
        ]
        changed = dict(
            self.seed["promotions"][0], discount_pct="99.00", updated_at="2026-11-03T00:00:00.000Z"
        )
        entries.append(self.record("promotions", changed, "bad-change"))
        self.data["promotion_reference"] = entries
        result = self.builder()
        self.assertIn("PROMOTION_VERSION_CONFLICT", [r for r, m in result.outcomes.values()])
        self.assertFalse(
            [p for p in result.out["dim_promotion"] if p["promotion_id"] == changed["promotion_id"]]
        )

    def test_conflicting_customer_versions_leave_a_gap_instead_of_guessing(self):
        customer = self.seed["customers"][0]
        conflict = dict(customer, is_active=False)
        self.data["customer_reference"].append(self.record("customers", conflict, "conflict"))
        self.data["store_sale_lines"] = [self.sale(customer_id=customer["customer_id"])]
        result = self.builder()
        self.assertFalse(result.out["fact_sales"])
        self.assertIn("DIMENSION_CONFLICT", [r for r, m in result.outcomes.values()])

    def test_correction_cannot_reassign_a_sale_identity(self):
        raw = self.sale()
        body = json.loads(raw["raw_payload"])
        body["quantity"] = -1
        raw["raw_payload"] = json.dumps(body)
        self.data["store_sale_lines"] = [raw]
        self.publish()
        ledger = Quarantine(self.root)
        uid = next(iter(ledger.rows()))
        with self.assertRaisesRegex(ValueError, "identity"):
            ledger.correct(
                uid, dict(body, sale_id="ANOTHER-SALE", quantity=2), "Attempted identity change"
            )

    def test_inventory_delete_requires_zero_stock_and_keeps_history(self):
        event, before, after = self.inventory()
        move = {
            "movement_id": "M3",
            "location_id": after["location_id"],
            "product_id": after["product_id"],
            "movement_seq": 3,
            "effective_ts": "2026-11-03T10:00:00.000Z",
            "movement_type": "ADJUSTMENT",
            "signed_qty": -98,
            "unit_cost": "40.0000",
        }

        def at(row, suffix):
            body = json.loads(row["raw_payload"])
            body["raw_payload"]["__$start_lsn"] = "0x" + suffix.zfill(20)
            row["raw_payload"] = json.dumps(body)
            return row

        zero = dict(after, on_hand_qty=0, last_movement_seq=3, updated_at=move["effective_ts"])
        self.data["inventory_movement_cdc"].append(
            at(event("dbo_inventory_movement", move, "m3", 2), "30")
        )
        self.data["inventory_balance_cdc"].extend(
            [
                at(event("dbo_inventory_balance", after, "b2", 3), "30"),
                at(event("dbo_inventory_balance", zero, "a2", 4), "30"),
                at(event("dbo_inventory_balance", zero, "delete", 1), "40"),
            ]
        )
        result = self.builder()
        self.assertTrue(result.out["inventory_current"][0]["is_deleted"])
        self.assertEqual(result.out["inventory_current"][0]["on_hand_qty"], 0)
        self.assertIn(1, [r["operation"] for r in result.out["inventory_history"]])

    def test_real_mode_rejects_future_sales(self):
        self.data["store_sale_lines"] = [self.sale()]
        builder = Builder(
            self.config,
            dict(self.settings, event_time_mode="real"),
            now=datetime(2026, 11, 1, tzinfo=timezone.utc),
        )
        builder.ingest(self.data)
        builder.finish()
        self.assertEqual(builder.out["fact_sales"], [])
        self.assertIn("FUTURE_EVENT", [r for r, m in builder.outcomes.values()])

    def test_configured_daily_control_requirement_is_enforced(self):
        self.data["store_sale_lines"] = [self.sale()]
        result = self.builder(settings=dict(self.settings, require_batch_controls=True))
        self.assertFalse(result.out["fact_sales"])
        self.assertIn("BATCH_CONTROL_REQUIRED", [r for r, m in result.outcomes.values()])

    def test_expired_correction_does_not_bypass_explicit_reopen(self):
        self.data["store_sale_lines"] = [self.sale()]
        product = self.data.pop("product_reference")
        start = datetime.now(timezone.utc)
        self.publish(now=start)
        ledger = Quarantine(self.root)
        uid = next(iter(ledger.rows()))
        candidate = json.loads(ledger.rows()[uid]["candidate_payload"])
        ledger.correct(uid, candidate, "First attempt while upstream product is missing")
        self.publish(now=start + timedelta(days=8))
        self.assertEqual(ledger.rows()[uid]["status"], "REJECTED")
        self.data["product_reference"] = product
        report = self.publish(now=start + timedelta(days=9))
        self.assertEqual(report["table_rows"]["fact_sales"], 0)
        with patch("retail.silver_store.datetime") as clock:
            clock.now.return_value = start + timedelta(days=9)
            ledger.correct(uid, candidate, "Explicit reopen after verified parent arrival")
        report = self.publish(now=start + timedelta(days=9))
        self.assertEqual(report["table_rows"]["fact_sales"], 1)
        self.assertEqual(ledger.rows()[uid]["status"], "REPROCESSED")

    def test_physical_count_uses_its_movement_cutoff_and_missing_counts_stay_null(self):
        self.inventory()
        key = {
            "location_id": self.location["location_id"],
            "product_id": self.product["product_id"],
        }
        first = {
            **key,
            "count_id": "C1",
            "line_no": 1,
            "count_version": 1,
            "count_ts": "2026-11-02T12:00:00.000Z",
            "cutoff_movement_seq": 2,
            "physical_qty": 96,
            "observed_by": "TEST",
        }
        second = dict(first, count_id="C2", count_ts="2026-11-03T12:00:00.000Z", physical_qty=98)
        self.data["physical_counts"] = [
            self.record("physical_counts", first, "c1"),
            self.record("physical_counts", second, "c2"),
        ]
        result = self.builder()
        by_date = {r["date_sk"]: r for r in result.out["fact_inventory"]}
        self.assertIsNone(by_date[20261101]["physical_qty"])
        self.assertEqual(by_date[20261102]["on_hand_qty"], 98)
        self.assertEqual(by_date[20261102]["book_qty_at_count"], 98)
        self.assertEqual(by_date[20261102]["physical_qty"], 96)
        self.assertEqual(by_date[20261102]["variance_qty"], -2)
