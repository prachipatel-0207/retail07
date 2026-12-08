"""Scheduler boundaries, durable queue recovery and checkpoint ordering."""

import copy
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from retail.business import RetailBusiness
from retail.cdc_pipeline import save_state
from retail.delivery import publish
from retail.local_runtime import (
    Runtime,
    atomic_delivery,
    closed_day,
    ingest_ready,
    validate_settings,
)
from retail.local_state import Broker, State, writer_lock
from retail.validation import ContractError


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {
            "database": "RetailPS07Simple",
            "source_system": "RETAIL_SQL",
            "source_epoch": "runtime-test",
        }
        save_state(self.root / "state/dataset.json", self.config)
        self.broker = Broker(self.root / "landing/stream/local-broker.sqlite", self.config)

    def test_intraday_test_is_explicit_replay_safe_and_keeps_daily_state_unchanged(self):
        settings = json.loads(
            (Path(__file__).resolve().parents[1] / "conf/scheduler.local.json").read_text()
        )
        runtime = Runtime(self.root, self.config, {"product_cache_delivery": "unused"}, settings)
        runtime.setup = Mock()
        runtime.plan = Mock(
            side_effect=lambda job, seq: {
                "when": "2026-12-03T08:00:00Z",
                "request_id": "old",
                "job": job,
            }
        )
        runtime.execute = Mock(side_effect=lambda plan: {"sale_id": plan["job"]})
        runtime.drain = Mock(return_value={})
        source = Mock()

        def delivery(output):
            return publish(output, {}, {})

        def batch(src, config, day, output, test_run_id=None):
            return publish(output, {}, {"test_run_id": test_run_id, "business_day_closed": False})

        with (
            patch("retail.local_runtime.connect_source") as connect,
            patch("retail.local_runtime.export_store_batch", side_effect=batch),
            patch("retail.local_runtime.related_export", side_effect=lambda src, p: delivery(p)),
            patch("retail.local_runtime.cached_products", side_effect=lambda cache, p: delivery(p)),
            patch(
                "retail.local_runtime.capture_loyalty", side_effect=lambda config, p: delivery(p)
            ),
        ):
            connect.return_value.__enter__.return_value = source
            result = runtime.test_sources("a" * 32)
            self.assertEqual(result, runtime.test_sources("a" * 32))
        self.assertEqual(runtime.execute.call_count, 2)
        self.assertFalse(result["daily_schedule_changed"])
        self.assertEqual(result["business_day"], "2026-12-03")
        self.assertIsNone(runtime.state.batch("2026-12-03"))
        manifest = json.loads((Path(result["batch_folder"]) / "sales/manifest.json").read_text())
        self.assertFalse(manifest["metadata"]["business_day_closed"])
        self.assertTrue(all(p["request_id"].startswith("test:") for p in result["plans"].values()))

    def test_daily_export_waits_until_india_cutoff(self):
        before = datetime(2026, 11, 3, 18, 34, 59, tzinfo=timezone.utc)
        after = datetime(2026, 11, 3, 18, 35, 0, tzinfo=timezone.utc)
        self.assertEqual(closed_day(before, "00:05:00").isoformat(), "2026-11-02")
        self.assertEqual(closed_day(after, "00:05:00").isoformat(), "2026-11-03")

    def test_accelerated_test_clock_stays_paused_between_runs(self):
        settings = json.loads(
            (Path(__file__).resolve().parents[1] / "conf/scheduler.test.json").read_text()
        )
        runtime = Runtime(self.root, self.config, {}, settings, "pause-test")
        runtime.clock = {
            "rate": 10,
            "origin": "2026-11-04T00:00:00+00:00",
            "wall_origin": 0,
            "paused": True,
        }
        self.assertEqual(runtime.now().isoformat(), "2026-11-04T00:00:00+00:00")

    def test_out_of_order_purchase_does_not_regress_current_loyalty_tier(self):
        latest = datetime(2026, 11, 5)
        source = Mock()

        def select(sql, *args):
            if "SELECT membership_id,tier,enrolled_at" in sql:
                return [
                    {"membership_id": "M1", "tier": "BRONZE", "enrolled_at": datetime(2026, 11, 1)}
                ]
            if "MAX(t.event_at)" in sql:
                return [{"latest": latest}]
            if "SUM(l.net_amount_ex_tax)" in sql:
                return [{"value": 6000 if args[-1] >= latest else 1000}]
            return [{"value": 0}]

        source._rows.side_effect = select
        RetailBusiness(source, self.config).refresh_tier("C1", datetime(2026, 11, 4))
        arguments = source.connection.execute.call_args.args
        self.assertEqual(arguments[1], "SILVER")
        self.assertEqual(arguments[2], latest)

    def test_queue_restart_preserves_offsets_and_rejects_changed_event(self):
        self.assertEqual(self.broker.append("e1", b'{"value":1}'), 0)
        restarted = Broker(self.root / "landing/stream/local-broker.sqlite", self.config)
        self.assertEqual(restarted.append("e1", b'{"value":1}'), 0)
        self.assertEqual(restarted.append("e2", b'{"value":2}'), 1)
        self.assertEqual([r["offset"] for r in restarted.read()], [0, 1])
        with self.assertRaises(ContractError):
            restarted.append("e1", b'{"value":999}')
        restarted.acknowledge(1)
        self.assertEqual([r["offset"] for r in self.broker.read()], [1])

    def test_crash_after_delta_commit_before_offset_ack_is_replay_safe(self):
        self.broker.append("e1", b'{"sale_id":"S-1"}')
        with patch.object(
            self.broker, "acknowledge", side_effect=RuntimeError("crash after Delta commit")
        ):
            with self.assertRaises(RuntimeError):
                ingest_ready(self.root, self.config, self.broker)
        self.assertEqual(self.broker.stats()["next_offset"], 0)
        retry = ingest_ready(self.root, self.config, self.broker)
        self.assertEqual(retry["total_inserted"], 0)
        self.assertEqual(self.broker.stats()["next_offset"], 1)

    def test_file_receipt_not_advanced_on_failed_delta_write(self):
        dest = self.root / "landing/api/capture"
        publish(dest, {"api_product_responses": [{"http_status": 200}]}, {})
        with patch(
            "retail.local_runtime.write_local_delta", side_effect=RuntimeError("disk unavailable")
        ):
            with self.assertRaises(RuntimeError):
                ingest_ready(self.root, self.config)
        self.assertEqual(ingest_ready(self.root, self.config)["total_inserted"], 1)
        self.assertEqual(ingest_ready(self.root, self.config)["total_inserted"], 0)

    def test_pending_task_survives_restart_with_exact_original_request(self):
        path = self.root / "state/tasks.sqlite"
        state = State(path)
        state.task("online", 0)
        original = {
            "sequence": 0,
            "request_id": "stable-request",
            "when": "2026-11-03T10:00:00.000Z",
        }
        state.plan("online", original)
        restarted = State(path)
        self.assertEqual(json.loads(restarted.task("online", 0)["pending"]), original)
        self.assertEqual(restarted.plan("online", {"request_id": "wrong-retry"}), original)
        restarted.complete("online", 0, {"sale_id": "S-1"}, 100)
        task = state.task("online", 0)
        self.assertIsNone(task["pending"])
        self.assertEqual(task["sequence"], 1)

    def test_one_writer_and_foreign_broker_identity_are_rejected(self):
        with writer_lock(self.root):
            with self.assertRaisesRegex(ContractError, "Another workflow writer"):
                with writer_lock(self.root):
                    pass
        with self.assertRaisesRegex(ContractError, "another source identity"):
            Broker(
                self.root / "landing/stream/local-broker.sqlite",
                dict(self.config, source_epoch="foreign"),
            )

    def test_incomplete_staging_delivery_is_never_ingested(self):
        staged = self.root / "landing/api/.pending-abandoned"
        publish(staged, {"api_product_responses": [{"not_published": True}]}, {})
        self.assertEqual(ingest_ready(self.root, self.config)["total_inserted"], 0)
        final = self.root / "landing/api/complete"
        atomic_delivery(
            final, lambda p: publish(p, {"api_product_responses": [{"published": True}]}, {})
        )
        self.assertEqual(ingest_ready(self.root, self.config)["total_inserted"], 1)

    def test_invalid_intervals_are_rejected(self):
        config = json.loads(
            (Path(__file__).resolve().parents[1] / "conf/scheduler.local.json").read_text()
        )
        validate_settings(config)
        for change in [
            {"online_interval_seconds": [0, 1]},
            {"offline_interval_seconds": [10, 1]},
            {"cdc_seconds": 0},
            {"clock_rate": 10000},
        ]:
            invalid = copy.deepcopy(config)
            invalid.update(change)
            with self.assertRaises(ContractError):
                validate_settings(invalid)

    def test_daily_export_is_once_per_day_with_late_correction_revision(self):
        config = json.loads(
            (Path(__file__).resolve().parents[1] / "conf/scheduler.test.json").read_text()
        )
        runtime = Runtime(self.root, self.config, {}, config, "batch-test")
        source = Mock()
        source._rows.return_value = [{"business_date": datetime(2026, 11, 3).date()}]
        items = [{"sale_id": "S1", "line_no": 1, "revision": 1}]
        source.store_sale_lines.side_effect = lambda day: list(items)

        def export(src, cfg, day, dest):
            return publish(dest, {"store_sale_lines": list(items)}, {"business_date": day})

        with (
            patch("retail.local_runtime.connect_source") as connect,
            patch("retail.local_runtime.export_store_batch", side_effect=export),
            patch(
                "retail.local_runtime.related_export",
                side_effect=lambda src, dest: publish(dest, {"customers": []}, {}),
            ),
        ):
            connect.return_value.__enter__.return_value = source
            when = "2026-11-03T18:30:06Z"  # India: Nov 4, 00:00:06, after test cutoff.
            first = runtime.batch(when)
            self.assertEqual(first["exports"], [{"date": "2026-11-03", "revision": 1, "lines": 1}])
            self.assertEqual(runtime.batch(when)["exports"], [])
            items.append({"sale_id": "S2", "line_no": 1, "revision": 1})
            correction = runtime.batch(when)
            self.assertEqual(
                correction["exports"], [{"date": "2026-11-03", "revision": 2, "lines": 2}]
            )
        old = self.root / "landing/batch/scheduled/2026-11-03/r0001/sales/store_sale_lines.ndjson"
        self.assertEqual(len(old.read_text().splitlines()), 1)
