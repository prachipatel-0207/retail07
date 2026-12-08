"""Source delivery reliability tests with controlled SQL/broker doubles."""

import copy
import json
import tempfile
import unittest
from contextlib import redirect_stderr
from datetime import date, datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from retail.delivery import verify
from retail.source_cli import main as source_main
from retail.source_delivery import (
    export_cdc,
    export_store_batch,
    parse_lsn,
    preview_online,
    publish_online,
    sale_event,
)
from retail.validation import ContractError


class FakeSource:
    def __init__(self, sales=None, online=None, changes=None):
        self.sales = sales or []
        self.online = online or []
        self.changes = changes or []
        self.marked = []
        self.attempted = []
        self.minimum = bytes.fromhex("00000000000000000001")
        self.maximum = bytes.fromhex("00000000000000000010")
        self.read_changes = False
        self.fail_mark = False

    def store_sale_lines(self, business_date):
        return self.sales

    def pending_online_events(self, limit):
        return self.online[:limit]

    def mark_online_published(self, identity):
        if self.fail_mark:
            raise RuntimeError("Database update failed after broker ack")
        self.marked.append(identity)

    def record_online_attempt(self, identity):
        self.attempted.append(identity)

    def cdc_bounds(self, capture_instance):
        return self.minimum, self.maximum

    def cdc_changes(self, capture_instance, lower, upper, limit):
        self.read_changes = True
        return self.changes


class FakeSender:
    def __init__(self, source, fail=False):
        self.source = source
        self.fail = fail
        self.sent = []

    def send(self, body, partition_key):
        if self.fail:
            raise RuntimeError("Broker unavailable")
        # The outbox must not be marked before the send/ack has completed.
        if body["event_id"] in self.source.marked:
            raise AssertionError("Outbox marked before sending")
        self.sent.append((body["event_id"], partition_key))


class SourceDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name) / "delivery"
        self.config = {"source_system": "RETAIL_SQL", "source_epoch": "test-v1"}

    def test_intraday_export_is_labelled_without_closing_the_business_day(self):
        result = export_store_batch(
            FakeSource(), self.config, "2026-12-03", self.output, test_run_id="daytime-test"
        )
        self.assertEqual(result["metadata"]["kind"], "TEST_INTRADAY_SNAPSHOT")
        self.assertFalse(result["metadata"]["business_day_closed"])
        self.assertFalse(result["metadata"]["sql_inventory_mutated"])

    def sale(self, channel="STORE", line_no=1, line_count=1):
        return {
            "sale_id": "S-100",
            "line_no": line_no,
            "sale_line_count": line_count,
            "channel": channel,
            "selling_location_id": "STR-001",
            "fulfillment_location_id": "STR-001" if channel == "STORE" else "WH-001",
            "customer_id": None,
            "product_id": "P-1",
            "sku": "SKU-1",
            "quantity": 2,
            "unit_price": Decimal("100.00"),
            "promotion_id": None,
            "promotion_rule_version": None,
            "gross_amount": Decimal("200.00"),
            "discount_amount": Decimal("0.00"),
            "net_amount_ex_tax": Decimal("200.00"),
            "tax_amount": Decimal("10.00"),
            "total_amount": Decimal("210.00"),
            "points_earned": 0,
            "currency": "INR",
            "sale_ts": datetime(2026, 11, 1, 10),
            "business_date": date(2026, 11, 1),
            "status": "COMPLETED",
            "revision": 1,
        }

    def online_row(self):
        body = sale_event(self.sale("ONLINE"), self.config)
        return {
            "event_id": body["event_id"],
            "sale_id": body["sale_id"],
            "sale_line_no": body["line_no"],
            "payload_json": json.dumps(body),
            "schema_version": 1,
            "channel": "ONLINE",
        }

    def change(self, operation):
        return {
            "location_id": "STR-001",
            "product_id": "P-1",
            "__$start_lsn": bytes.fromhex("00000000000000000002"),
            "__$seqval": bytes.fromhex("00000000000000000001"),
            "__$operation": operation,
            "on_hand_qty": 100 if operation == 3 else 98,
            "unit_cost": Decimal("40.0000"),
            "source_commit_time_raw": "2026-11-01T15:30:00",
        }

    def test_store_batch_complete_basket_and_financial_control(self):
        source = FakeSource(
            sales=[self.sale(line_no=1, line_count=2), self.sale(line_no=2, line_count=2)]
        )
        manifest = export_store_batch(source, self.config, "2026-11-01", self.output)
        verify(self.output)
        totals = json.loads((self.output / "source_control_totals.ndjson").read_text())
        self.assertEqual(totals["line_count"], 2)
        self.assertEqual(totals["basket_count"], 1)
        self.assertEqual(totals["sale_net_ex_tax"], "400.00")
        self.assertFalse(manifest["metadata"]["sql_inventory_mutated"])

    def test_incomplete_basket_has_no_published_delivery(self):
        source = FakeSource(sales=[self.sale(line_count=2)])
        with self.assertRaisesRegex(ContractError, "Incomplete"):
            export_store_batch(source, self.config, "2026-11-01", self.output)
        self.assertFalse(self.output.exists())

    def test_store_batch_rejects_online_data(self):
        with self.assertRaisesRegex(ContractError, "different channel"):
            export_store_batch(
                FakeSource(sales=[self.sale("ONLINE")]), self.config, "2026-11-01", self.output
            )

    def test_duplicate_source_lines_fail(self):
        with self.assertRaisesRegex(ContractError, "duplicate"):
            export_store_batch(
                FakeSource(sales=[self.sale(), self.sale()]), self.config, "2026-11-01", self.output
            )

    def test_invalid_money_fails_before_publication(self):
        row = self.sale()
        row["net_amount_ex_tax"] = Decimal("190.00")
        with self.assertRaisesRegex(ContractError, "equations"):
            export_store_batch(FakeSource(sales=[row]), self.config, "2026-11-01", self.output)

    def test_empty_source_is_explicit_not_fake_sales(self):
        manifest = export_store_batch(FakeSource(), self.config, "2026-11-01", self.output)
        verify(self.output)
        self.assertTrue(manifest["metadata"]["source_has_no_sales"])
        self.assertEqual((self.output / "store_sale_lines.ndjson").stat().st_size, 0)

    def test_event_identity_is_stable_and_revision_aware(self):
        first = sale_event(self.sale(), self.config)
        self.assertEqual(first["event_id"], sale_event(self.sale(), self.config)["event_id"])
        changed = self.sale()
        changed["revision"] = 2
        self.assertNotEqual(first["event_id"], sale_event(changed, self.config)["event_id"])

    def test_online_preview_does_not_send_or_mark(self):
        source = FakeSource(online=[self.online_row()])
        preview_online(source, self.config, 100, self.output)
        verify(self.output)
        self.assertEqual(source.marked, [])
        self.assertEqual(source.attempted, [])

    def test_acknowledged_send_then_marks_outbox(self):
        source = FakeSource(online=[self.online_row()])
        sender = FakeSender(source)
        result = publish_online(source, self.config, 100, sender)
        self.assertEqual(source.marked, [sender.sent[0][0]])
        self.assertEqual(sender.sent[0][1], "S-100")
        self.assertEqual(result["delivery_semantics"], "AT_LEAST_ONCE")

    def test_broker_failure_never_marks_outbox(self):
        source = FakeSource(online=[self.online_row()])
        with self.assertRaises(RuntimeError):
            publish_online(source, self.config, 100, FakeSender(source, fail=True))
        self.assertEqual(source.marked, [])
        self.assertEqual(len(source.attempted), 1)

    def test_sdk_construction_failure_does_not_log_connection_secret(self):
        secret = "DO_NOT_PRINT_THIS_CONNECTION_STRING"
        config = Path(__file__).resolve().parents[1] / "conf/source.local.json"
        error_output = StringIO()
        with (
            patch.dict("os.environ", {"RETAIL_EVENTHUB_CONNECTION_STRING": secret}),
            patch("retail.eventhub_sender.EventHubSender", side_effect=RuntimeError(secret)),
            redirect_stderr(error_output),
        ):
            code = source_main(["--config", str(config), "publish-online", "--send"])
        self.assertEqual(code, 1)
        self.assertNotIn(secret, error_output.getvalue())

    def test_sql_failure_after_ack_retries_same_event_id(self):
        source = FakeSource(online=[self.online_row()])
        source.fail_mark = True
        sender = FakeSender(source)
        with self.assertRaises(RuntimeError):
            publish_online(source, self.config, 100, sender)
        source.fail_mark = False
        publish_online(source, self.config, 100, sender)
        self.assertEqual(sender.sent[0][0], sender.sent[1][0])

    def test_wrong_epoch_is_not_published(self):
        source = FakeSource(online=[self.online_row()])
        wrong = copy.deepcopy(self.config)
        wrong["source_epoch"] = "another-dataset"
        sender = FakeSender(source)
        with self.assertRaisesRegex(ContractError, "identity/channel/epoch"):
            publish_online(source, wrong, 100, sender)
        self.assertEqual(sender.sent, [])

    def test_outbox_payload_must_match_its_sql_sale_parent(self):
        row = self.online_row()
        row["sale_id"] = "DIFFERENT-PARENT"
        source = FakeSource(online=[row])
        sender = FakeSender(source)
        with self.assertRaises(ContractError):
            publish_online(source, self.config, 100, sender)
        self.assertEqual(source.attempted, [])
        self.assertEqual(sender.sent, [])

    def test_cdc_keeps_both_update_images_and_native_sequence(self):
        source = FakeSource(changes=[self.change(3), self.change(4)])
        manifest = export_cdc(
            source,
            self.config,
            "dbo_inventory_balance",
            "0x00000000000000000001",
            "0x00000000000000000010",
            self.output,
        )
        verify(self.output)
        rows = [
            json.loads(line)
            for line in (self.output / "inventory_cdc_changes.ndjson").read_text().splitlines()
        ]
        self.assertEqual([row["raw_payload"]["__$operation"] for row in rows], [3, 4])
        self.assertNotEqual(rows[0]["record_id"], rows[1]["record_id"])
        self.assertEqual(rows[0]["raw_payload"]["__$start_lsn"], "0x00000000000000000002")
        self.assertFalse(manifest["metadata"]["cursor_advanced"])

    def test_cdc_retention_gap_fails_without_reading_or_advancing(self):
        source = FakeSource()
        with self.assertRaisesRegex(ContractError, "retention gap"):
            export_cdc(
                source,
                self.config,
                "dbo_inventory_balance",
                "0x00000000000000000000",
                "0x00000000000000000010",
                self.output,
            )
        self.assertFalse(source.read_changes)
        self.assertFalse(self.output.exists())

    def test_cdc_overflow_is_not_silently_truncated(self):
        source = FakeSource(changes=[self.change(3), self.change(4)])
        with self.assertRaisesRegex(ContractError, "never truncate"):
            export_cdc(
                source,
                self.config,
                "dbo_inventory_balance",
                "0x00000000000000000001",
                "0x00000000000000000010",
                self.output,
                limit=1,
            )
        self.assertFalse(self.output.exists())

    def test_cdc_identifier_is_whitelisted(self):
        with self.assertRaises(ContractError):
            export_cdc(
                FakeSource(),
                self.config,
                "dbo_inventory_balance;DROP TABLE x",
                "0x00000000000000000001",
                "0x00000000000000000010",
                self.output,
            )

    def test_invalid_lsn_fails(self):
        for value in ["1", "0x123", "0x" + "GG" * 10, None]:
            with self.assertRaises(ContractError):
                parse_lsn(value)


if __name__ == "__main__":
    unittest.main()
