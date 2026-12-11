"""Denormalized source payloads, version compatibility and frozen batch exports."""

import copy
import json
import tempfile
import unittest
from pathlib import Path

from retail.file_source import FileStore
from retail.reference import generate
from retail.source_delivery import export_store_batch, sale_event
from retail.validation import ContractError


class SaleContextTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        config = {
            "environment": "local",
            "source_epoch": "test-v2",
            "seed": 7,
            "start_at": "2026-11-01T00:00:00.000Z",
            "synthetic_product_count": 6,
            "store_count": 2,
            "warehouse_count": 1,
            "customer_count": 6,
            "target_stock_qty": 100,
            "reorder_fraction": "0.1000",
            "lead_time_minutes": 120,
        }
        cfg = self.root / "config.json"
        cfg.write_text(json.dumps(config))
        generate(cfg, self.root / "seed")

        def first(entity):
            return json.loads(
                (self.root / "seed" / (entity + ".ndjson")).read_text().splitlines()[0]
            )

        product, location = first("products"), first("locations")
        self.config = {"source_system": "RETAIL_SQL", "source_epoch": "test-v2"}
        self.row = {
            "sale_id": "S-TEST",
            "line_no": 1,
            "sale_line_count": 1,
            "channel": "STORE",
            "selling_location_id": location["location_id"],
            "fulfillment_location_id": location["location_id"],
            "customer_id": None,
            "product_id": product["product_id"],
            "sku": product["sku"],
            "quantity": 1,
            "unit_price": "100.00",
            "promotion_id": None,
            "promotion_rule_version": None,
            "gross_amount": "100.00",
            "discount_amount": "0.00",
            "net_amount_ex_tax": "100.00",
            "tax_amount": "5.00",
            "total_amount": "105.00",
            "points_earned": 0,
            "currency": "INR",
            "sale_ts": config["start_at"],
            "business_date": "2026-11-01",
            "status": "COMPLETED",
            "revision": 1,
            "source_context": {
                "origin": "TRANSACTION_SNAPSHOT",
                "captured_at": config["start_at"],
                "product": product,
                "selling_location": location,
                "fulfillment_location": location,
                "customer": None,
                "membership": None,
                "promotion": None,
            },
        }

    def test_v2_is_self_contained_and_legacy_v1_is_still_readable(self):
        body = sale_event(self.row, self.config)
        self.assertEqual(body["schema_version"], 2)
        self.assertTrue(body["source_context"]["product"]["product_name"])
        self.assertTrue(body["source_context"]["selling_location"]["location_name"])
        old = copy.deepcopy(self.row)
        del old["source_context"]
        self.assertEqual(sale_event(old, self.config)["schema_version"], 1)

    def test_partial_or_mismatched_context_is_rejected(self):
        partial = copy.deepcopy(self.row)
        del partial["source_context"]["product"]["product_name"]
        with self.assertRaises(ContractError):
            sale_event(partial, self.config)
        mismatch = copy.deepcopy(self.row)
        mismatch["source_context"]["product"]["product_id"] = "P-OTHER"
        with self.assertRaisesRegex(ContractError, "references"):
            sale_event(mismatch, self.config)

    def file_source(self, body, changed_quantity=None):
        source = FileStore({"database": "RetailPS07QA", **self.config}, root=self.root / "source")
        header = {
            k: body[k]
            for k in (
                "sale_id",
                "channel",
                "selling_location_id",
                "customer_id",
                "currency",
                "sale_ts",
                "business_date",
                "status",
            )
        }
        header["line_count"] = body["sale_line_count"]
        line = {
            k: v
            for k, v in self.row.items()
            if k not in {"source_context", "sku", "sale_line_count", *header}
        }
        line["sale_id"] = body["sale_id"]
        if changed_quantity is not None:
            line["quantity"] = changed_quantity
        product = copy.deepcopy(body["source_context"]["product"])
        product["sku"] = "LATER-MASTER-SKU"
        source.initialize(
            {
                "identity": source.identity,
                "seed_digest": "seed",
                "version": 0,
                "masters": {"products": [product]},
                "sales": {
                    body["sale_id"]: {"header": header, "lines": [line], "snapshots": [body]}
                },
            }
        )
        return source

    def test_batch_uses_frozen_snapshot_after_master_sku_change(self):
        body = sale_event(self.row, self.config)
        source = self.file_source(body)
        export_store_batch(source, self.config, "2026-11-01", self.root / "batch")
        actual = json.loads((self.root / "batch/store_sale_lines.ndjson").read_text())
        self.assertEqual(actual, body)

    def test_snapshot_cannot_hide_a_changed_financial_line(self):
        body = sale_event(self.row, self.config)
        source = self.file_source(body, changed_quantity=9)
        with self.assertRaisesRegex(ContractError, "immutable"):
            source.store_sale_lines("2026-11-01")
