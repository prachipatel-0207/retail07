"""Offline deployment wiring and source time/rounding rules."""

import tomllib
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import yaml

from retail.business import business_date, money


class ConfigurationTests(unittest.TestCase):
    def test_four_sources_have_wheel_tasks_and_environment_targets(self):
        root = Path(__file__).resolve().parents[1]
        config = yaml.safe_load((root / "databricks.yml").read_text())
        jobs = yaml.safe_load((root / "resources/bronze.job.yml").read_text())["resources"]["jobs"]
        package = tomllib.loads((root / "pyproject.toml").read_text())
        self.assertEqual(set(config["targets"]), {"dev", "qa", "prod"})
        self.assertEqual(set(jobs), {"bronze_api", "bronze_batch", "bronze_cdc", "bronze_stream"})
        for key, job in jobs.items():
            self.assertEqual(len(job["tasks"]), 1)
            self.assertEqual(job["tasks"][0]["task_key"], key)
            self.assertNotIn("depends_on", job["tasks"][0])
            self.assertNotIn(
                "schedule", job
            )  # Recurrence belongs to the protected local coordinator.
            self.assertEqual(job["max_concurrent_runs"], 1)
            self.assertFalse(job["queue"]["enabled"])
            self.assertEqual(job["performance_target"], "STANDARD")
            self.assertLessEqual(job["timeout_seconds"], 900)
            self.assertEqual(job["tasks"][0]["max_retries"], 0)
            self.assertIn(
                job["tasks"][0]["python_wheel_task"]["entry_point"], package["project"]["scripts"]
            )

    def test_source_money_rounding_and_local_business_date(self):
        self.assertEqual(money(Decimal("1.005")), Decimal("1.01"))
        self.assertEqual(business_date(datetime(2026, 11, 1, 20)).isoformat(), "2026-11-02")
