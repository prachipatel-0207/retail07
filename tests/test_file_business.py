"""Business/file crash recovery, no partial stock, isolation and source semantics."""

import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from retail.business import RetailBusiness
from retail.file_source import FileStore
from retail.reference import generate
from retail.validation import ContractError


class Inventory:
    def __init__(self, files):
        self.files = files
        self.rows = {}
        self.requests = {}
        self.applied = 0

    def setup_inventory_requests(self):
        pass

    def initialize_inventory(self, balances, start, digest):
        self.rows = {
            (r["location_id"], r["product_id"]): {**r, "last_movement_seq": 1}
            for r in copy.deepcopy(balances)
        }

    def inventory_balance(self, location, product):
        return copy.deepcopy(self.rows.get((location, product)))

    def inventory_rows(self):
        return copy.deepcopy(list(self.rows.values()))

    def apply_inventory(self, request_id, fingerprint, commands):
        if request_id in self.requests:
            if self.requests[request_id] != fingerprint:
                raise ContractError("Request conflict")
            return
        draft = copy.deepcopy(self.rows)
        for c in commands:
            b = draft[(c["location_id"], c["product_id"])]
            if b["on_hand_qty"] + c["delta"] < b["reserved_qty"]:
                raise ContractError("Insufficient inventory")
            b["on_hand_qty"] += c["delta"]
            b["last_movement_seq"] += 1
        self.rows = draft
        self.requests[request_id] = fingerprint
        self.applied += 1


class FileBusinessTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        settings = json.loads((Path(__file__).resolve().parents[1] / "conf/local.json").read_text())
        settings.update(
            synthetic_product_count=4,
            store_count=1,
            warehouse_count=1,
            customer_count=4,
            start_at="2026-11-01T00:00:00.000Z",
        )
        (self.root / "config.json").write_text(json.dumps(settings))
        generate(self.root / "config.json", self.root / "seed")
        self.config = {
            "database": "RetailPS07QA",
            "source_epoch": settings["source_epoch"],
            "source_system": "RETAIL_SQL",
            "eventhub_name": "pos-qa",
        }
        self.files = FileStore(self.config, self.root / "source")
        self.inventory = Inventory(self.files)
        self.business = RetailBusiness(self.inventory, self.config)
        self.business.load_seed(self.root / "seed")
        self.product = self.files.master("products")[0]["product_id"]
        self.when = "2026-11-02T10:00:00.000Z"

    def buy(self, request="buy", quantity=2):
        return self.business.purchase(
            request,
            "ONLINE",
            "WH-001",
            [{"product_id": self.product, "quantity": quantity}],
            self.when,
            "C-000002",
        )

    def test_purchase_is_denormalized_and_exact_retry_does_not_repeat_stock(self):
        first = self.buy()
        balance = self.inventory.inventory_balance("WH-001", self.product)
        self.assertEqual(balance["on_hand_qty"], 98)
        self.assertEqual(self.buy(), first)
        self.assertEqual(self.inventory.applied, 1)
        event = json.loads(self.files.pending_online_events(1)[0]["payload_json"])
        self.assertEqual(event["source_context"]["product"]["product_id"], self.product)
        self.assertEqual(event["sale_line_count"], 1)
        with self.assertRaises(ContractError):
            self.buy(quantity=3)

    def test_invalid_later_line_does_not_partially_change_inventory_or_source(self):
        before = copy.deepcopy(self.inventory.rows)
        with self.assertRaises(ContractError):
            self.business.purchase(
                "bad",
                "ONLINE",
                "WH-001",
                [
                    {"product_id": self.product, "quantity": 2},
                    {"product_id": "UNKNOWN", "quantity": 1},
                ],
                self.when,
            )
        self.assertEqual(self.inventory.rows, before)
        self.assertEqual(self.files.snapshot()["sales"], {})
        self.assertFalse((self.files.root / "pending.json").exists())

    def test_crash_after_sql_commit_before_file_commit_recovers_without_double_deduction(self):
        from retail.file_source import atomic_json

        crashed = [False]

        def write(path, value):
            if Path(path).name == "state.json" and not crashed[0]:
                crashed[0] = True
                raise OSError("simulated file-write interruption after SQL commit")
            return atomic_json(path, value)

        with patch("retail.file_source.atomic_json", side_effect=write):
            with self.assertRaises(OSError):
                self.buy()
        self.assertEqual(
            self.inventory.inventory_balance("WH-001", self.product)["on_hand_qty"], 98
        )
        self.assertEqual(self.files.snapshot()["sales"], {})
        self.assertTrue((self.files.root / "pending.json").exists())
        restarted = RetailBusiness(self.inventory, self.config)
        result = restarted.purchase(
            "buy",
            "ONLINE",
            "WH-001",
            [{"product_id": self.product, "quantity": 2}],
            self.when,
            "C-000002",
        )
        self.assertEqual(self.inventory.applied, 1)
        self.assertIn(result["sale_id"], self.files.snapshot()["sales"])
        self.assertFalse((self.files.root / "pending.json").exists())

    def test_returns_are_limited_and_restock_once(self):
        sale = self.buy()
        returned = self.business.return_sale(
            "return", sale["sale_id"], 1, 1, "WH-001", "2026-11-03T00:00:00Z"
        )
        self.assertEqual(
            self.inventory.inventory_balance("WH-001", self.product)["on_hand_qty"], 99
        )
        self.assertEqual(
            self.business.return_sale(
                "return", sale["sale_id"], 1, 1, "WH-001", "2026-11-03T00:00:00Z"
            ),
            returned,
        )
        with self.assertRaises(ContractError):
            self.business.return_sale(
                "over", sale["sale_id"], 1, 2, "WH-001", "2026-11-03T00:00:00Z"
            )

    def test_replenishment_waits_for_receipt_and_avoids_duplicate_orders(self):
        self.buy(quantity=95)
        first = self.business.replenish("order", self.when)
        self.assertEqual(len(first["orders_created"]), 1)
        self.assertEqual(self.business.replenish("order2", self.when)["orders_created"], [])
        self.assertEqual(self.inventory.inventory_balance("WH-001", self.product)["on_hand_qty"], 5)
        self.business.receive_due("receipt", "2026-11-02T13:00:00Z")
        self.assertEqual(
            self.inventory.inventory_balance("WH-001", self.product)["on_hand_qty"], 100
        )

    def test_physical_loss_is_file_state_and_does_not_change_book_stock(self):
        self.business.count(
            "count",
            self.when,
            [{"location_id": "WH-001", "product_id": self.product, "quantity": 2}],
        )
        row = next(
            r
            for r in self.files.snapshot()["counts"]
            if r["location_id"] == "WH-001" and r["product_id"] == self.product
        )
        self.assertEqual(row["physical_qty"], 98)
        self.assertEqual(
            self.inventory.inventory_balance("WH-001", self.product)["on_hand_qty"], 100
        )

    def test_environment_mismatch_cannot_read_another_source(self):
        wrong = FileStore({**self.config, "database": "RetailPS07Simple"}, self.files.root)
        with self.assertRaises(ContractError):
            wrong.snapshot()

    def test_source_api_works_without_sql_access(self):
        from http.server import ThreadingHTTPServer
        from threading import Thread
        from urllib.request import ProxyHandler, build_opener

        from retail.loyalty_api import handler

        with (
            patch("retail.loyalty_api.FileStore", return_value=self.files),
            patch("retail.sources.connect_source", side_effect=RuntimeError("SQL offline")),
        ):
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler(self.config))
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with build_opener(ProxyHandler({})).open(
                    f"http://127.0.0.1:{server.server_port}/customers?page_size=2"
                ) as response:
                    body = json.load(response)
                self.assertEqual(len(body["data"]), 2)
                self.assertTrue(body["has_more"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join()
