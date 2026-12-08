"""Protected-trial guard and durable cloud replay/recovery contracts."""

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from test_bronze import FakeAdls

from retail.delivery import publish
from retail.trial_cloud import (
    assert_protected_trial,
    capture_events,
    download_delivery,
    stream_groups,
    upload_plan,
    validate_delivery_epoch,
)
from retail.validation import ContractError


class TrialCloudTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.account = {
            "subscription_id": "trial-id",
            "billing_policy": "protected-free-trial-only",
            "source_epoch": "isolated-v1",
            "eventhub_namespace": "test-ns",
            "eventhub_name": "pos-dev",
        }

    def subscription(self, **changes):
        result = {
            "subscriptionId": "trial-id",
            "state": "Enabled",
            "subscriptionPolicies": {"quotaId": "FreeTrial_2014-09-01", "spendingLimit": "On"},
        }
        result.update(changes)
        return result

    def event(self, sequence, body=b'{"sale_id":"sale-1"}'):
        return SimpleNamespace(
            sequence_number=sequence,
            offset=str(sequence * 100),
            enqueued_time=datetime(2026, 11, 26, tzinfo=timezone.utc),
            body=[body],
        )

    def test_stop_interrupts_upload_before_reading_the_next_delivery(self):
        from retail.trial_cloud import sync_files

        with patch(
            "retail.trial_cloud.upload_plan", return_value=[("cdc", self.root / "not-opened")]
        ):
            result = sync_files(
                self.root, self.root, self.account, None, 8, should_stop=lambda: True
            )
        self.assertEqual(result["deliveries"], [])

    def test_guard_rejects_upgrade_disabled_limit_and_wrong_subscription(self):
        assert_protected_trial(self.account, self.subscription())
        bad = [
            self.subscription(state="Disabled"),
            self.subscription(subscriptionId="another-account"),
            self.subscription(
                subscriptionPolicies={"quotaId": "PayAsYouGo", "spendingLimit": "Off"}
            ),
            self.subscription(
                subscriptionPolicies={"quotaId": "FreeTrial_2014-09-01", "spendingLimit": "Off"}
            ),
            self.subscription(subscriptionPolicies={}),
        ]
        for subscription in bad:
            with self.subTest(subscription=subscription), self.assertRaises(ContractError):
                assert_protected_trial(self.account, subscription)

    def test_failed_cloud_write_never_advances_stream_checkpoint_and_retry_recovers(self):
        remote = FakeAdls(fail_after=1)
        events = [self.event(0), self.event(1, b"\xff\x00")]
        with self.assertRaises(OSError):
            capture_events(events, "0", self.root, self.account, remote)
        self.assertFalse((self.root / "state/eventhub.json").exists())
        remote.fail_after = None
        self.assertEqual(capture_events(events, "0", self.root, self.account, remote), 2)
        self.assertEqual(capture_events(events, "0", self.root, self.account, remote), 0)
        ready = next(path for path in remote.dirs if "/ready/" in path)
        local = download_delivery(remote, ready, self.root / "download")
        groups = stream_groups(local, "isolated-v1", "test-ns/pos-dev")
        self.assertEqual(len(groups["online_sale_events"]), 2)
        self.assertEqual(
            groups["online_sale_events"][1]["_parse_error"], "INVALID_UTF8_BASE64_RETAINED"
        )
        self.assertEqual(groups["online_sale_events"][0]["_offset"], 0)
        self.assertEqual(download_delivery(remote, ready, local), local)

    def test_stream_gap_is_blocked_before_upload_or_checkpoint(self):
        remote = FakeAdls()
        with self.assertRaisesRegex(ContractError, "gap"):
            capture_events([self.event(3)], "0", self.root, self.account, remote)
        self.assertFalse(remote.files)
        self.assertFalse((self.root / "state/eventhub.json").exists())

    def test_crash_after_cloud_commit_before_checkpoint_reuses_ready_delivery(self):
        remote = FakeAdls()
        events = [self.event(0)]
        with patch("retail.trial_cloud.save_state", side_effect=OSError("checkpoint failed")):
            with self.assertRaises(OSError):
                capture_events(events, "0", self.root, self.account, remote)
        ready_before = {path for path in remote.dirs if "/ready/" in path}
        self.assertEqual(len(ready_before), 1)
        self.assertEqual(capture_events(events, "0", self.root, self.account, remote), 1)
        self.assertEqual({path for path in remote.dirs if "/ready/" in path}, ready_before)

    def test_bounded_cdc_discovery_interleaves_balance_and_movement(self):
        for capture in ["dbo_inventory_balance", "dbo_inventory_movement"]:
            for interval in ["0001-0002", "0003-0004"]:
                path = self.root / "landing/cdc/changes" / capture / interval / "manifest.json"
                path.parent.mkdir(parents=True)
                path.write_text("{}")
        plan = list(upload_plan(self.root))
        self.assertEqual(
            {folder.parent.name for _, folder in plan[:2]},
            {"dbo_inventory_balance", "dbo_inventory_movement"},
        )

    def test_download_detects_tampering(self):
        remote = FakeAdls()
        capture_events([self.event(0)], "0", self.root, self.account, remote)
        ready = next(path for path in remote.dirs if "/ready/" in path)
        remote.files[ready + "/eventhub_events.ndjson"] = b'{"tampered":true}\n'
        with self.assertRaises(ContractError):
            download_delivery(remote, ready, self.root / "download")
        self.assertFalse((self.root / "download").exists())

    def test_download_rejects_unsafe_manifest_paths_before_fetching(self):
        import hashlib

        remote = FakeAdls()
        body = json.dumps({"files": [{"path": "../outside.ndjson"}]}).encode()
        ready = "retail/dev/stream/ready/" + hashlib.sha256(body).hexdigest()
        remote.files[ready + "/manifest.json"] = body
        with self.assertRaisesRegex(ContractError, "Unsafe"):
            download_delivery(remote, ready, self.root / "download")

    def test_old_epoch_is_rejected(self):
        publish(self.root / "old", {"store_sale_lines": [{"source_epoch": "old-v1"}]}, {})
        with self.assertRaises(ContractError):
            validate_delivery_epoch(self.root / "old", "isolated-v1")

    def test_upload_discovery_excludes_test_preview_and_archive(self):
        for relative in [
            "landing/api/scheduled/local/product_api/000/manifest.json",
            "landing/api/scheduled/test/product_api/000/manifest.json",
            "preview/run1/api/manifest.json",
            "archive/api/manifest.json",
        ]:
            path = self.root / relative
            path.parent.mkdir(parents=True)
            path.write_text("{}")
        plan = list(upload_plan(self.root))
        self.assertEqual(len(plan), 1)
        self.assertEqual(plan[0][0], "api")
        self.assertIn("local", str(plan[0][1]))
