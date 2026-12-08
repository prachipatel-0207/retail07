"""Reference file integrity, routing, history and reversible legacy retirement."""

import json
import tempfile
import unittest
from pathlib import Path

from retail.bronze import REFERENCE_TABLES, delivery_records, write_local_delta
from retail.delivery import publish
from retail.reference_files import (
    archive_legacy_tables,
    read_reference_files,
    reference_records,
    split_reference_delivery,
    transaction_delivery,
)
from retail.validation import ContractError


class ReferenceFilesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_mixed_batch_keeps_sales_but_never_materializes_master_tables(self):
        folder = self.root / "input"
        publish(
            folder,
            {
                "products": [{"product_id": "P1"}],
                "store_sale_lines": [{"sale_id": "S1"}],
                "inventory_balances": [{"product_id": "P1"}],
            },
            {"source_epoch": "v1"},
        )
        groups = delivery_records(folder, "batch", "v1")
        self.assertEqual(set(groups), {"store_sale_lines"})
        version = split_reference_delivery(
            folder, self.root / "reference", "v1", "2026-11-01T00:00:00Z"
        )
        self.assertEqual(split_reference_delivery(version, self.root / "reference", "v1"), version)
        refs = reference_records(version, "v1")
        self.assertEqual(set(refs), {"product_reference"})
        self.assertIn("inventory_initial_seed", reference_records(version, "v1", include_seed=True))
        self.assertEqual(
            (folder / "products.ndjson").read_bytes(), (version / "products.ndjson").read_bytes()
        )

    def test_epoch_and_checksum_fail_closed(self):
        folder = self.root / "input"
        publish(folder, {"products": [{"product_id": "P1"}]}, {"source_epoch": "old"})
        with self.assertRaises(ContractError):
            split_reference_delivery(folder, self.root / "reference", "v1")
        version = split_reference_delivery(folder, self.root / "reference", "old")
        with self.assertRaises(ContractError):
            split_reference_delivery(version, self.root / "reference", "v1")
        (version / "products.ndjson").write_text("{}\n")
        with self.assertRaises(ContractError):
            reference_records(version, "old")

    def test_new_batch_delivery_contains_only_transaction_files(self):
        folder = self.root / "mixed"
        publish(
            folder,
            {"customers": [{"customer_id": "C1"}], "loyalty_ledger": [{"entry": "E1"}]},
            {"source_epoch": "v1"},
        )
        batch = transaction_delivery(folder, self.root / "batch", "v1")
        manifest = json.loads((batch / "manifest.json").read_text())
        self.assertEqual([x["path"] for x in manifest["files"]], ["loyalty_ledger.ndjson"])
        self.assertEqual(
            (folder / "loyalty_ledger.ndjson").read_bytes(),
            (batch / "loyalty_ledger.ndjson").read_bytes(),
        )
        self.assertEqual(transaction_delivery(folder, self.root / "batch", "v1"), batch)

    def test_distinct_reference_versions_preserve_history_and_same_origin_deduplicates(self):
        first = self.root / "reference/source-seed"
        publish(
            first, {"products": [{"product_id": "P1", "category": "A"}]}, {"source_epoch": "v1"}
        )
        split_reference_delivery(first, self.root / "reference", "v1")
        second = self.root / "landing/batch/scheduled/day/r0001/reference"
        publish(
            second, {"products": [{"product_id": "P1", "category": "B"}]}, {"source_epoch": "v1"}
        )
        split_reference_delivery(second, self.root / "reference", "v1")
        records, versions = read_reference_files(self.root, "v1")
        self.assertEqual(len(records["product_reference"]), 2)
        self.assertEqual(
            {json.loads(r["raw_payload"])["category"] for r in records["product_reference"]},
            {"A", "B"},
        )
        self.assertEqual(len(versions), 4)

    def test_archival_preserves_original_reference_observation_identity_and_time(self):
        folder = self.root / "reference/source-seed"
        publish(folder, {"products": [{"product_id": "P1"}]}, {"source_epoch": "v1"})
        old = reference_records(folder, "v1")
        old["product_reference"][0]["_ingested_at"] = "2026-11-01T00:00:00.000000Z"
        write_local_delta(self.root / "bronze", old)
        report = archive_legacy_tables(self.root)
        self.assertEqual(report["archived_tables"], ["product_reference"])
        self.assertFalse((self.root / "bronze/product_reference").exists())
        self.assertTrue((Path(report["archive"]) / "product_reference/_delta_log").exists())
        new, _ = read_reference_files(self.root, "v1")
        self.assertEqual(
            new["product_reference"][0]["_ingest_id"], old["product_reference"][0]["_ingest_id"]
        )
        self.assertEqual(new["product_reference"][0]["_ingested_at"], "2026-11-01 00:00:00.000000Z")
        self.assertEqual(len(REFERENCE_TABLES), 8)
