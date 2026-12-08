"""Coordinator protects credits and acknowledges only successful input snapshots."""

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from retail.source_scheduler import watch
from retail.validation import ContractError


class WatchTests(unittest.TestCase):
    def make_workspace(self, root):
        state = root / "state"
        state.mkdir()
        (state / "bundle.json").write_text(
            json.dumps(
                {
                    "resources": {
                        "jobs": {
                            f"bronze_{s}": {"id": i}
                            for i, s in enumerate(("api", "batch", "cdc", "stream"), 1)
                        }
                    }
                }
            )
        )
        return SimpleNamespace(
            state=state,
            account={"source_epoch": "test"},
            run_source=Mock(return_value={"run_id": 99}),
            api=Mock(return_value={"runs": []}),
        )

    def test_unprotected_trial_stops_before_monitor_or_submission(self):
        with patch("retail.source_scheduler.protected_trial", side_effect=ContractError("blocked")):
            with patch("retail.source_scheduler.InputMonitor") as monitor:
                with self.assertRaises(ContractError):
                    watch(SimpleNamespace(account={}))
                monitor.assert_not_called()

    def test_start_budget_and_unacknowledged_pending_input_survive_restart(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workspace = self.make_workspace(root)
            with (
                patch("retail.source_scheduler.ROOT", root),
                patch("retail.source_scheduler.protected_trial"),
                patch("retail.source_scheduler.InputMonitor") as factory,
                patch("retail.source_scheduler.time.monotonic", side_effect=[0, 1, 2, 11]),
                patch("retail.source_scheduler.time.sleep"),
            ):
                factory.return_value.fingerprint.return_value = "new"
                result = watch(workspace, duration=10, max_starts=1)
            self.assertEqual(result["session_starts"], 1)
            workspace.run_source.assert_called_once_with("api")
            record = json.loads((workspace.state / "source-scheduler.json").read_text())["sources"][
                "api"
            ]
            self.assertEqual(record["submitted_fingerprint"], "new")
            self.assertNotIn("committed_fingerprint", record)
            self.assertEqual(record["run_id"], 99)

    def test_daily_limit_blocks_more_starts_across_sessions(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workspace = self.make_workspace(root)
            day = datetime.now(timezone(timedelta(hours=5, minutes=30))).date().isoformat()
            (workspace.state / "source-scheduler.json").write_text(
                json.dumps({"source_epoch": "test", "sources": {}, "days": {day: 12}})
            )
            with (
                patch("retail.source_scheduler.ROOT", root),
                patch("retail.source_scheduler.protected_trial"),
                patch("retail.source_scheduler.InputMonitor") as factory,
                patch("retail.source_scheduler.time.monotonic", side_effect=[0, 1]),
            ):
                result = watch(workspace, duration=10, max_starts=4)
                factory.return_value.fingerprint.assert_not_called()
            self.assertEqual(result["session_starts"], 0)
            workspace.run_source.assert_not_called()


class EmptyEnvironmentTests(unittest.TestCase):
    def test_missing_ready_directory_is_empty_but_missing_container_is_an_error(self):
        from azure.core.exceptions import ResourceNotFoundError

        from retail.source_scheduler import InputMonitor

        monitor = InputMonitor.__new__(InputMonitor)
        monitor.account = {"environment": "qa"}
        monitor.storage = Mock()
        error = ResourceNotFoundError("not uploaded yet")
        error.error_code = "PathNotFound"
        monitor.storage.get_file_system_client.return_value.get_paths.side_effect = error
        self.assertIsNone(monitor.fingerprint("api"))
        monitor.storage.get_file_system_client.return_value.get_paths.assert_called_once_with(
            path="retail/qa/api/ready", recursive=True
        )
        error.error_code = "FilesystemNotFound"
        with self.assertRaises(ResourceNotFoundError):
            monitor.fingerprint("api")
