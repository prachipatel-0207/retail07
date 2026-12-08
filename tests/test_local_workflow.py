"""Four-source local orchestration, read-only SQL and replay protection."""

import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from retail.cdc_pipeline import save_state
from retail.delivery import publish
from retail.local_workflow import dataset_scope, generate, ingest, inspect, query, run_path, tables
from retail.validation import ContractError


class LocalWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = {
            "database": "RetailPS07Simple",
            "source_system": "RETAIL_SQL",
            "source_epoch": "test-v1",
        }
        dataset_scope(self.root, self.config, create=True)
        self.plan = {
            "run_id": "test001",
            "status": "GENERATED",
            "source_epoch": "test-v1",
            "baskets": 6,
            "seed": 7,
            "live_api": False,
            "start_at": "2026-11-07T10:00:00Z",
        }
        save_state(run_path(self.root, "test001"), self.plan)
        save_state(self.root / "state/active.json", {"run_id": "test001"})
        self.sale = {
            "sale_id": "S-TEST",
            "quantity": 2,
            "source_context": {"product": {"product_name": "Snapshot product"}},
        }
        publish(self.root / "landing/batch/test001/sales", {"store_sale_lines": [self.sale]}, {})
        publish(
            self.root / "landing/api/test001/products",
            {"api_product_responses": [{"http_status": 200, "body_text": '{"product":{}}'}]},
            {},
        )
        publish(
            self.root / "landing/cdc/bootstrap",
            {
                "inventory_cdc_changes": [
                    {
                        "record_kind": "SNAPSHOT",
                        "capture_instance": "dbo_inventory_balance",
                        "raw_payload": {"location_id": "STR-001", "on_hand_qty": 98},
                    }
                ]
            },
            {},
        )
        publish(
            self.root / "landing/stream/test001",
            {"online_sale_events": [self.sale]},
            {
                "kind": "LOCAL_STREAM_TRANSPORT_FIXTURE",
                "topic": "pos-test001",
                "partition": 0,
            },
        )

    def silent(self, fn, *args, **kwargs):
        with redirect_stdout(StringIO()):
            return fn(*args, **kwargs)

    def test_all_four_sources_ingest_and_replay_without_duplicates(self):
        first = self.silent(ingest, self.root)
        self.assertEqual(sum(first.values()), 4)
        second = self.silent(ingest, self.root)
        self.assertTrue(all(value == 0 for value in second.values()))
        counts = self.silent(tables, self.root)
        self.assertEqual(len(counts), 4)
        result = self.silent(
            query,
            self.root,
            "SELECT json_extract(raw_payload, '$.source_context.product.product_name') name FROM bronze.store_sale_lines",
        )
        self.assertEqual(result, [{"name": "Snapshot product"}])
        result = self.silent(
            query, self.root, "SELECT _source_type, _offset FROM bronze.online_sale_events"
        )
        self.assertEqual(result, [{"_source_type": "stream", "_offset": 0}])

    def test_inspection_keeps_sources_separate_and_raw_unchanged(self):
        file = self.root / "landing/batch/test001/sales/store_sale_lines.ndjson"
        before = file.read_bytes()
        result = self.silent(inspect, self.root)
        self.assertEqual({item["source"] for item in result}, {"api", "batch", "stream", "cdc"})
        self.assertEqual(file.read_bytes(), before)
        self.assertTrue((self.root / "preview/test001/files.json").exists())

    def test_query_rejects_mutation_and_data_remains_queryable(self):
        self.silent(ingest, self.root)
        import sqlite3

        for sql in [
            "DELETE FROM bronze.store_sale_lines",
            "ATTACH DATABASE ':memory:' AS other",
            "PRAGMA database_list",
        ]:
            with self.assertRaises(sqlite3.Error):
                self.silent(query, self.root, sql)
        result = self.silent(query, self.root, "SELECT COUNT(*) n FROM bronze.store_sale_lines")
        self.assertEqual(result, [{"n": 1}])

    def test_completed_run_does_not_create_more_source_transactions(self):
        config = self.config
        with patch("retail.local_workflow.connect_source") as connect:
            result = self.silent(generate, self.root, config, {}, "test001")
            self.assertTrue(result["already_generated"])
            connect.assert_not_called()
            with self.assertRaisesRegex(ContractError, "different settings"):
                generate(self.root, config, {}, "test001", baskets=8)
        for invalid in ["../escape", "a/b", "", "x" * 25]:
            with self.assertRaises(ContractError):
                run_path(self.root, invalid)

    def test_old_database_or_epoch_cannot_use_this_output_tree(self):
        for changes in [{"database": "RetailPS07"}, {"source_epoch": "old-v1"}]:
            with self.assertRaisesRegex(ContractError, "refusing to mix"):
                dataset_scope(self.root, dict(self.config, **changes))

    def test_unregistered_historical_deliveries_cannot_be_adopted_silently(self):
        other = self.root / "unregistered"
        publish(other / "landing/batch/old/sales", {"store_sale_lines": [self.sale]}, {})
        with self.assertRaisesRegex(ContractError, "must be archived"):
            dataset_scope(other, self.config, create=True)

    def test_foreign_source_payload_is_not_written_to_bronze(self):
        publish(
            self.root / "landing/batch/test001/foreign",
            {"store_sale_lines": [{"sale_id": "OLD-SALE", "source_epoch": "old-v1"}]},
            {},
        )
        with self.assertRaisesRegex(ContractError, "another source epoch"):
            self.silent(ingest, self.root)
        # API may already be ingested, but the foreign sales payload must never land.
        self.assertFalse((self.root / "bronze/store_sale_lines").exists())
