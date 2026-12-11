"""Native Silver publication schemas and shared correction safety."""

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

from retail.databricks_silver import SPARK_TYPES, spark_schema
from retail.silver_schema import SCHEMAS, verify_model
from retail.silver_store import evaluate_silver_inputs, quarantine_rows, validate_correction
from retail.validation import ContractError


class NativeSilverTests(unittest.TestCase):
    def test_acceptance_counts_include_sales_outside_recent_preview(self):
        from retail.databricks_silver import sale_evidence

        inputs = {"store_sale_lines": [], "online_sale_events": [], "inventory_movement_cdc": []}
        for number in range(30):
            sale_id = str(number)
            inputs["store_sale_lines"].append({"raw_payload": json.dumps({"sale_id": sale_id})})
            inputs["inventory_movement_cdc"].append(
                {"raw_payload": json.dumps({"raw_payload": {"sale_id": sale_id}})}
            )
        counts = sale_evidence(inputs, [{"sale_id": "0"}])
        self.assertEqual(counts["store_sale_lines"]["0"], 1)
        self.assertEqual(counts["inventory_movement_cdc"]["0"], 1)
        self.assertEqual(counts["fact_sales"]["0"], 1)

    def test_every_column_has_an_explicit_spark_type_including_empty_tables(self):
        for name, fields in SCHEMAS.items():
            schema = spark_schema(name)
            for field in fields.split():
                key, kind = field.split(":")
                self.assertIn(f"`{key}` {SPARK_TYPES[kind]}", schema)
        self.assertIn("DECIMAL(18,4)", spark_schema("fact_sales"))

    def test_null_pk_and_dangling_fk_abort_publication(self):
        with self.assertRaisesRegex(ValueError, "null primary key"):
            verify_model({"dim_product": [{"product_sk": None}]})
        with self.assertRaisesRegex(ValueError, "foreign key"):
            verify_model({"fact_sales": [{"sale_line_sk": 1, "product_sk": 99}]})

    def test_correction_cannot_reidentify_sale_or_cdc_or_api(self):
        cases = [
            ({"sale_id": "S1"}, {"sale_id": "S2"}),
            ({"raw_payload": {"__$operation": 3}}, {"raw_payload": {"__$operation": 4}}),
            (
                {"original_capture": {"barcode": "1", "validation": {"http_status": 503}}},
                {"original_capture": {"barcode": "1", "validation": {"http_status": 200}}},
            ),
        ]
        for old, replacement in cases:
            with self.assertRaises(ContractError):
                validate_correction({"candidate_payload": json.dumps(old)}, replacement, "verified")
        with self.assertRaises(ContractError):
            validate_correction(None, {}, "verified")

    def test_billing_guard_precedes_silver_submission(self):
        from retail.databricks_deploy import Workspace

        workspace = object.__new__(Workspace)
        workspace.account = {}
        with patch(
            "retail.databricks_deploy.protected_trial", side_effect=ContractError("blocked")
        ):
            with patch.object(workspace, "api") as api:
                with self.assertRaises(ContractError):
                    workspace.run_silver()
                api.assert_not_called()

    def test_bad_runtime_configuration_fails_the_build_not_all_sale_records(self):
        with self.assertRaisesRegex(ContractError, "source_system"):
            evaluate_silver_inputs({}, {"source_epoch": "test"}, {}, {}, [])

    def test_recovered_record_keeps_first_seen_on_further_valid_replays(self):
        first = "2026-11-01T00:00:00.000Z"
        old = {
            "q": {
                "status": "REPROCESSED",
                "first_seen": first,
                "last_attempt": first,
                "reprocess_attempts": 2,
                "failed_rule": "MISSING_REFERENCE",
                "failure_reason": "late parent",
                "resolved_at": "2026-11-02T00:00:00.000Z",
            }
        }
        node = SimpleNamespace(
            table="t",
            child="",
            body={},
            row={
                "_ingest_id": "i",
                "_source_type": "batch",
                "_source_system": "RETAIL_SQL",
                "_batch_id": "b",
                "raw_payload": "{}",
            },
        )
        builder = SimpleNamespace(
            now=datetime(2026, 11, 3, tzinfo=timezone.utc),
            items={"q": node},
            outcomes={"q": (None, None)},
        )
        row = quarantine_rows(builder, old, {}, {"quarantine_sla_days": 7})[0]
        self.assertEqual(row["first_seen"], first)
        self.assertEqual(row["resolved_at"], old["q"]["resolved_at"])
        self.assertEqual(row["reprocess_attempts"], 3)

    def test_native_job_is_finite_serial_and_unscheduled(self):
        root = Path(__file__).resolve().parents[1]
        job = yaml.safe_load((root / "resources/silver.job.yml").read_text())["resources"]["jobs"][
            "silver_ingestion"
        ]
        self.assertEqual(job["max_concurrent_runs"], 1)
        self.assertFalse(job["queue"]["enabled"])
        self.assertEqual(job["performance_target"], "STANDARD")
        self.assertEqual(job["timeout_seconds"], 1800)
        self.assertNotIn("schedule", job)
        self.assertNotIn("job_clusters", job)
        self.assertEqual(job["tasks"][0]["max_retries"], 0)
