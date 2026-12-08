"""Network polling and exact-cohort recovery must not repeat cloud submissions."""

import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from retail.databricks_deploy import Workspace
from retail.validation import ContractError


class DeliveryRecoveryTests(unittest.TestCase):
    def test_dns_retry_only_for_read_requests(self):
        workspace = SimpleNamespace(executable="databricks", env={})
        failure = subprocess.CompletedProcess([], 1, "", "dial tcp: no such host")
        success = subprocess.CompletedProcess([], 0, '{"state":"SUCCESS"}', "")
        with (
            patch("retail.databricks_deploy.subprocess.run", side_effect=[failure, success]) as run,
            patch("time.sleep"),
        ):
            self.assertEqual(Workspace.cli(workspace, "api", "get", "/runs")["state"], "SUCCESS")
            self.assertEqual(run.call_count, 2)
        with (
            patch("retail.databricks_deploy.subprocess.run", return_value=failure) as run,
            patch("time.sleep"),
        ):
            with self.assertRaises(ContractError):
                Workspace.cli(workspace, "api", "post", "/run-now")
            self.assertEqual(run.call_count, 1)

    def test_resume_acknowledges_existing_cohort_without_new_generation(self):
        from retail.ci_delivery import resume_test

        with tempfile.TemporaryDirectory() as temp:
            coordinator = Mock()
            coordinator.state = {
                "cohort": {
                    "required": {"api": "capture"},
                    "reference": "masters",
                    "token": "sealed",
                },
                "silver": {},
            }
            coordinator.tick.side_effect = lambda *a, **k: coordinator.state["silver"].update(
                committed_fingerprint="sealed"
            )
            coordinator.records.return_value = {"silver": {"last_result": "SUCCESS"}}
            flow = {
                "status": "FAILED",
                "transport_pending": {"events": 0, "files": 0},
                "cloud_starts": 5,
                "test_id": "same-test",
                "error": "temporary DNS failure",
            }
            with (
                patch("retail.ci_delivery.Coordinator", return_value=coordinator),
                patch("retail.ci_delivery.data_root", return_value=Path(temp)),
            ):
                result = resume_test(SimpleNamespace(account={}), flow)
            self.assertEqual(result["status"], "COMPLETE")
            self.assertEqual(result["cloud_starts"], 5)
            self.assertEqual(result["test_id"], "same-test")
            self.assertNotIn("error", result)
            self.assertEqual(result["recovery"]["previous_error"], "temporary DNS failure")
            self.assertFalse(coordinator.tick.call_args.kwargs["allow_bronze"])
