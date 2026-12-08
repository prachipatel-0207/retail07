"""Business contract and delivery tests; no Azure or legacy files required."""

import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from retail.cache import import_cache
from retail.delivery import json_line, publish, verify
from retail.reference import generate
from retail.validation import ContractError, validate_record, validate_seed


class FoundationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = {
            "environment": "local",
            "source_epoch": "test-v1",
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
        self.config_file = self.root / "config.json"
        self.config_file.write_text(json.dumps(self.config), encoding="utf-8")

    def seed(self):
        destination = self.root / "reference"
        generate(self.config_file, destination)
        return {
            p.stem: [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines()]
            for p in destination.glob("*.ndjson")
        }

    def cache_row(self, barcode="3017620422003", name="Cached product"):
        return {
            "barcode": barcode,
            "validation": {"http_status": 200},
            "final_response": {
                "status": "success",
                "product": {"code": barcode, "product_name": name, "brands": "Example brand"},
            },
        }

    def import_rows(self, rows):
        source = self.root / "old_raw.jsonl"
        source.write_text("".join(json_line(row) for row in rows), encoding="utf-8")
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        result = import_cache(source, self.root / "import")
        self.assertEqual(before, hashlib.sha256(source.read_bytes()).hexdigest())
        verify(self.root / "import")
        return result

    def test_generated_seed_has_consistent_keys_stock_and_policy(self):
        data = self.seed()
        validate_seed(data)
        self.assertEqual(len(data["inventory_balances"]), 6 * 3)
        self.assertEqual(len(data["memberships"]), 3)
        self.assertTrue(all(r["barcode"] is None for r in data["products"]))
        self.assertTrue(all(r["on_hand_qty"] == 100 for r in data["inventory_balances"]))

    def test_same_seed_produces_byte_identical_delivery(self):
        for name in ["one", "two"]:
            generate(self.config_file, self.root / name)
            verify(self.root / name)
        self.assertEqual(
            {p.name: p.read_bytes() for p in (self.root / "one").iterdir()},
            {p.name: p.read_bytes() for p in (self.root / "two").iterdir()},
        )

    def test_duplicate_product_key_fails(self):
        data = self.seed()
        data["products"].append(copy.deepcopy(data["products"][0]))
        with self.assertRaisesRegex(ContractError, "Duplicate products"):
            validate_seed(data)

    def test_unknown_stock_location_fails(self):
        data = self.seed()
        data["inventory_balances"][0]["location_id"] = "MISSING"
        with self.assertRaisesRegex(ContractError, "unknown location"):
            validate_seed(data)

    def test_excess_reservation_fails(self):
        data = self.seed()
        data["inventory_balances"][0]["reserved_qty"] = 101
        with self.assertRaisesRegex(ContractError, "Reservations"):
            validate_seed(data)

    def test_every_balance_requires_a_policy(self):
        data = self.seed()
        data["inventory_policies"].pop()
        with self.assertRaisesRegex(ContractError, "replenishment policy"):
            validate_seed(data)

    def test_unknown_promotion_version_fails(self):
        data = self.seed()
        data["promotion_products"][0]["rule_version"] = 99
        with self.assertRaisesRegex(ContractError, "promotion version"):
            validate_seed(data)

    def test_duplicate_customer_membership_fails(self):
        data = self.seed()
        extra = copy.deepcopy(data["memberships"][0])
        extra["membership_id"] = "SECOND"
        data["memberships"].append(extra)
        with self.assertRaisesRegex(ContractError, "at most one"):
            validate_seed(data)

    def test_invalid_date_and_decimal_formats_fail(self):
        data = self.seed()
        product = copy.deepcopy(data["products"][0])
        product["list_price"] = 12.5
        with self.assertRaises(ContractError):
            validate_record("products", product)
        product = copy.deepcopy(data["products"][0])
        product["updated_at"] = "2026-02-30T00:00:00.000Z"
        with self.assertRaises(ContractError):
            validate_record("products", product)

    def test_existing_delivery_is_never_overwritten(self):
        publish(self.root / "delivery", {"x": [{"a": 1}]}, {})
        before = (self.root / "delivery" / "x.ndjson").read_bytes()
        with self.assertRaises(FileExistsError):
            publish(self.root / "delivery", {"x": [{"a": 2}]}, {})
        self.assertEqual(before, (self.root / "delivery" / "x.ndjson").read_bytes())

    def test_tampered_delivery_is_detected(self):
        publish(self.root / "delivery", {"x": [{"a": 1}]}, {})
        (self.root / "delivery" / "x.ndjson").write_text('{"a":2}\n', encoding="utf-8")
        with self.assertRaisesRegex(ContractError, "integrity mismatch"):
            verify(self.root / "delivery")

    def test_manifest_path_traversal_is_rejected(self):
        folder = self.root / "delivery"
        manifest = publish(folder, {"x": []}, {})
        manifest["files"][0]["path"] = "../outside.ndjson"
        (folder / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaises(ContractError):
            verify(folder)

    def test_cache_optional_enrichment_missing_is_not_rejected(self):
        row = self.cache_row()
        row["final_response"]["product"].pop("brands")
        result = self.import_rows([row])
        self.assertEqual(result["metadata"]["accepted_rows"], 1)
        accepted = json.loads((self.root / "import" / "catalog.ndjson").read_text())
        self.assertIsNone(accepted["brand"])
        self.assertEqual(accepted["category"], "UNCLASSIFIED")

    def test_cache_missing_name_and_duplicate_are_preserved_as_rejects(self):
        result = self.import_rows(
            [self.cache_row(), self.cache_row(), self.cache_row("12345678", " ")]
        )
        self.assertEqual(result["metadata"]["source_rows"], 3)
        self.assertEqual(result["metadata"]["accepted_rows"], 1)
        self.assertEqual(result["metadata"]["rejected_rows"], 2)
        reasons = [
            json.loads(line)["failure_reason"]
            for line in (self.root / "import" / "rejected.ndjson").read_text().splitlines()
        ]
        self.assertCountEqual(reasons, ["DUPLICATE_BARCODE", "PRODUCT_NAME_MISSING"])

    def test_cache_malformed_line_does_not_drop_raw_evidence(self):
        source = self.root / "broken.jsonl"
        source.write_text('{"broken"\n', encoding="utf-8")
        result = import_cache(source, self.root / "import")
        self.assertEqual(result["metadata"]["source_rows"], 1)
        self.assertEqual(result["metadata"]["rejected_rows"], 1)
        self.assertEqual(result["metadata"]["accepted_rows"], 0)

    def test_cached_product_id_remains_stable_when_catalog_grows(self):
        def run(rows, suffix):
            catalog = self.root / f"catalog-{suffix}.ndjson"
            catalog.write_text(
                "".join(
                    json_line(
                        {
                            "barcode": b,
                            "product_name": "Product",
                            "brand": None,
                            "category": "UNCLASSIFIED",
                            "source_record_id": b,
                        }
                    )
                    for b in rows
                )
            )
            generate(self.config_file, self.root / suffix, catalog)
            return {
                row["barcode"]: row["product_id"]
                for row in map(
                    json.loads, (self.root / suffix / "products.ndjson").read_text().splitlines()
                )
            }

        first = run(["3017620422003"], "before")
        expanded = run(["12345678", "3017620422003"], "after")
        self.assertEqual(first["3017620422003"], expanded["3017620422003"])


if __name__ == "__main__":
    unittest.main()
