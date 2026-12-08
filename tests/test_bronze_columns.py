"""Projection parity, malformed values, and additive migration preservation."""

import json
import tempfile
import unittest
from pathlib import Path

from retail.bronze import COLUMNS, raw_envelope, write_local_delta
from retail.bronze_columns import (
    SPECS,
    columns_for,
    consistent,
    local_backfill,
    project,
    sql_expression,
)


class BronzeColumnTests(unittest.TestCase):
    def row(self, body):
        return raw_envelope(json.dumps(body), "batch", "RETAIL_SQL", "epoch", "batch", "identity")

    def test_sale_context_and_bad_numeric_text_survive_without_business_casts(self):
        row = self.row(
            {
                "sale_id": "S1",
                "quantity": "bad-number",
                "source_context": {"product": {"product_name": "Café", "brand": "B"}},
            }
        )

        expanded = project("store_sale_lines", row)

        self.assertEqual(expanded["sale_id"], "S1")

        self.assertEqual(expanded["quantity"], "bad-number")

        self.assertEqual(expanded["product_name"], "Café")

        self.assertEqual({k: expanded[k] for k in COLUMNS}, row)

        self.assertTrue(consistent("store_sale_lines", expanded))

        expanded["sale_id"] = "different"

        self.assertFalse(consistent("store_sale_lines", expanded))

    def test_both_cdc_update_images_and_lsn_are_flat_without_changing_grain(self):
        for operation, quantity in ((3, 10), (4, 8)):
            row = self.row(
                {
                    "record_kind": "CHANGE",
                    "capture_instance": "dbo_inventory_balance",
                    "raw_payload": {
                        "location_id": "WH1",
                        "product_id": "P1",
                        "on_hand_qty": quantity,
                        "__$operation": operation,
                        "__$start_lsn": "0x123",
                    },
                }
            )

            flat = project("inventory_balance_cdc", row)

            self.assertEqual(flat["operation"], str(operation))

            self.assertEqual(flat["on_hand_qty"], str(quantity))

            self.assertEqual(flat["start_lsn"], "0x123")

            self.assertEqual(flat["raw_payload"], row["raw_payload"])

    def test_cached_and_live_api_products_and_page_array_are_exposed(self):
        product = {"code": "123", "product_name": "Milk", "brands": "B"}

        cached = self.row(
            {
                "capture_mode": "CACHED_RESPONSE_REPLAY",
                "original_capture": {
                    "validation": {"http_status": 200},
                    "final_response": {"product": product},
                },
            }
        )

        live = self.row({"http_status": 200, "body_text": json.dumps({"product": product})})

        for row in (cached, live):
            flat = project("api_product_responses", row)

            self.assertEqual(
                (flat["barcode"], flat["product_name"], flat["http_status"]), ("123", "Milk", "200")
            )

        page = project(
            "api_customer_membership",
            self.row(
                {
                    "body_text": json.dumps(
                        {
                            "page": 1,
                            "has_more": False,
                            "data": [{"customer_id": "C1"}, {"customer_id": "C2"}],
                        }
                    )
                }
            ),
        )

        self.assertEqual(json.loads(page["customer_records"])[1]["customer_id"], "C2")

        self.assertEqual(page["has_more"], "false")

    def test_malformed_and_scalar_json_remain_one_raw_row(self):
        for raw in ("{bad", "[]", "42", "null"):
            row = raw_envelope(raw, "batch", "SQL", "epoch", "b", raw)

            flat = project("store_sale_lines", row)

            self.assertIsNone(flat["sale_id"])

            self.assertEqual(flat["raw_payload"], raw)

            self.assertEqual(flat["_parse_error"], row["_parse_error"])

    def test_legacy_delta_backfill_preserves_all_raw_columns_and_is_replay_safe(self):
        import pyarrow as pa
        from deltalake import DeltaTable, write_deltalake

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "store_sale_lines"

            rows = [self.row({"sale_id": "S1", "quantity": 2})]

            from datetime import datetime

            types = {
                "_ingested_at": pa.timestamp("us", tz="UTC"),
                "_partition": pa.int32(),
                "_offset": pa.int64(),
                "_line_number": pa.int64(),
            }
            schema = pa.schema([pa.field(c, types.get(c, pa.string())) for c in COLUMNS])
            legacy = [dict(rows[0], _ingested_at=datetime.fromisoformat(rows[0]["_ingested_at"]))]
            write_deltalake(str(path), pa.Table.from_pylist(legacy, schema=schema), mode="error")

            original = DeltaTable(str(path)).to_pyarrow_table(columns=COLUMNS).to_pylist()

            self.assertTrue(local_backfill(path, "store_sale_lines"))

            self.assertFalse(local_backfill(path, "store_sale_lines"))

            dt = DeltaTable(str(path))

            self.assertEqual(dt.to_pyarrow_table(columns=COLUMNS).to_pylist(), original)

            self.assertEqual(
                dt.to_pyarrow_table(columns=["sale_id"]).to_pylist(), [{"sale_id": "S1"}]
            )

            self.assertEqual(
                write_local_delta(Path(folder), {"store_sale_lines": rows})["store_sale_lines"], 0
            )

    def test_silver_quarantines_projection_mismatch_without_altering_raw(self):
        from retail.silver import Builder

        row = project("store_sale_lines", self.row({"sale_id": "S1"}))
        row["sale_id"] = "tampered"
        builder = Builder({"source_epoch": "epoch"}, {})
        item = builder.item("store_sale_lines", row)
        self.assertEqual(builder.outcomes[item.uid][0], "BRONZE_PROJECTION")
        self.assertEqual(json.loads(row["raw_payload"])["sale_id"], "S1")

    def test_migration_submission_reserves_one_slot_and_never_resubmits_same_version(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch

        from retail.databricks_deploy import Workspace
        from retail.full_flow import india_day

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            jobs = {
                "bronze_" + name: {"id": i}
                for i, name in enumerate(("api", "batch", "cdc", "stream"), 1)
            }
            jobs["silver_ingestion"] = {"id": 5}
            (root / "bundle.json").write_text(json.dumps({"resources": {"jobs": jobs}}))
            (root / "source-scheduler.json").write_text(json.dumps({"days": {india_day(): 10}}))
            workspace = SimpleNamespace(
                state=root,
                account={},
                api=Mock(
                    side_effect=lambda method, *args: {"runs": []}
                    if method == "get"
                    else {"run_id": 7}
                ),
                journal_submission=Mock(),
            )
            with (
                patch("retail.databricks_deploy.ROOT", root),
                patch("retail.databricks_deploy.protected_trial", return_value={}),
            ):
                first = Workspace.migrate_columns(workspace)
                second = Workspace.migrate_columns(workspace)
            self.assertEqual(first, second)
            self.assertEqual(sum(c.args[0] == "post" for c in workspace.api.call_args_list), 1)
            ledger = json.loads((root / "source-scheduler.json").read_text())
            self.assertEqual(ledger["days"][india_day()], 11)

    def test_every_physical_feed_has_unique_additive_columns_and_registered_paths(self):
        for table, spec in SPECS.items():
            cols = columns_for(table)

            self.assertEqual(len(cols), len(set(cols)), table)

            self.assertEqual(cols[: len(COLUMNS)], COLUMNS)

            for paths in spec.values():
                self.assertIn("get_json_object", sql_expression(paths))
