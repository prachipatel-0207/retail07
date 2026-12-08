"""Real local Delta tests plus HTTP/ADLS boundary tests without Azure credentials."""

import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

from retail.adls import upload_delivery
from retail.api_source import fetch_json
from retail.bronze import broker_record, delivery_records, write_local_delta
from retail.delivery import publish


class Response:
    status = 200
    headers = {}

    def __init__(self, body):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def read(self):
        return self.body


class RemoteFile:
    def __init__(self, fs, path):
        self.fs, self.path = fs, path

    def upload_data(self, data, **kwargs):
        if not data:
            return  # Match the real DataLakeFileClient empty-upload no-op.
        self.fs.uploads += 1
        if self.fs.fail_after and self.fs.uploads > self.fs.fail_after:
            raise OSError("upload failed")
        self.fs.files[self.path] = data

    def create_file(self):
        self.fs.files[self.path] = b""

    def download_file(self, **kwargs):
        return self

    def readall(self):
        return self.fs.files[self.path]


class RemoteDirectory:
    def __init__(self, fs, path):
        self.fs, self.path = fs, path

    def exists(self):
        return self.path in self.fs.dirs

    def create_directory(self):
        self.fs.dirs.add(self.path)

    def get_file_client(self, name):
        return RemoteFile(self.fs, self.path + "/" + name)

    def rename_directory(self, target):
        dest = target.removeprefix(self.fs.file_system_name + "/")
        self.fs.dirs.add(dest)
        for key in list(self.fs.files):
            if key.startswith(self.path + "/"):
                self.fs.files[dest + key[len(self.path) :]] = self.fs.files.pop(key)
        self.fs.dirs.discard(self.path)


class FakeAdls:
    file_system_name = "landing"

    def __init__(self, fail_after=None):
        self.files = {}
        self.dirs = set()
        self.uploads = 0
        self.fail_after = fail_after

    def get_directory_client(self, path):
        return RemoteDirectory(self, path)


class BronzeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_empty_cdc_file_is_created_and_replay_verifies_it(self):
        folder = self.root / "empty-cdc"
        publish(folder, {"inventory_cdc_changes": []}, {"kind": "EMPTY_NATIVE_CDC_INTERVAL"})
        remote = FakeAdls()
        result = upload_delivery(folder, remote, "retail/dev", "cdc")
        self.assertEqual(remote.files[result["path"] + "/inventory_cdc_changes.ndjson"], b"")
        self.assertTrue(upload_delivery(folder, remote, "retail/dev", "cdc")["already_published"])

    def test_delta_file_replay_preserves_raw_duplicates_without_ingesting_same_file_twice(self):
        delivery = self.root / "input"
        publish(delivery, {"store_sale_lines": [{"sale_id": "A"}, {"sale_id": "A"}]}, {})
        groups = delivery_records(delivery, "batch", "epoch")
        self.assertEqual(len(groups["store_sale_lines"]), 2)
        self.assertEqual(write_local_delta(self.root / "bronze", groups)["store_sale_lines"], 2)
        self.assertEqual(write_local_delta(self.root / "bronze", groups)["store_sale_lines"], 0)
        from deltalake import DeltaTable

        rows = DeltaTable(str(self.root / "bronze/store_sale_lines")).to_pyarrow_table().to_pylist()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["raw_payload"], rows[1]["raw_payload"])

    def test_malformed_json_is_retained_not_dropped_before_silver(self):
        folder = self.root / "input"
        folder.mkdir()
        content = b'{"bad"\n{"quantity":-3}\n'
        (folder / "store_sale_lines.ndjson").write_bytes(content)
        (folder / "manifest.json").write_text(
            json.dumps(
                {
                    "files": [
                        {
                            "path": "store_sale_lines.ndjson",
                            "row_count": 2,
                            "byte_count": len(content),
                            "sha256": hashlib.sha256(content).hexdigest(),
                        }
                    ]
                }
            )
        )
        rows = delivery_records(folder, "batch", "epoch")["store_sale_lines"]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["raw_payload"], '{"bad"')
        self.assertEqual(rows[0]["_parse_error"], "MALFORMED_JSON")
        self.assertIsNone(rows[1]["_parse_error"])
        self.assertIn("-3", rows[1]["raw_payload"])
        write_local_delta(self.root / "bronze", {"store_sale_lines": rows})

    def test_fault_injection_changes_only_new_delivery_copy(self):
        from retail.faults import inject

        folder = self.root / "input"
        publish(
            folder,
            {"store_sale_lines": [{"product_id": "P1", "quantity": 2} for _ in range(150)]},
            {},
        )
        before = (folder / "store_sale_lines.ndjson").read_bytes()
        output = self.root / "faulty"
        result = inject(folder, output, rate=0.02)
        self.assertEqual(before, (folder / "store_sale_lines.ndjson").read_bytes())
        self.assertEqual(len(result["metadata"]["faults"]), 3)
        records = delivery_records(output, "batch", "epoch")["store_sale_lines"]
        self.assertEqual(len(records), 150)
        self.assertEqual(sum(r["_parse_error"] is not None for r in records), 1)

    def test_stream_offsets_define_replay_identity_not_business_event_id(self):
        a = broker_record(b'{"event_id":"same"}', "pos", 0, 1, "epoch")
        b = broker_record(b'{"event_id":"same"}', "pos", 0, 2, "epoch")
        self.assertNotEqual(a["_ingest_id"], b["_ingest_id"])
        groups = {"online_sale_events": [a, b]}
        self.assertEqual(write_local_delta(self.root / "bronze", groups)["online_sale_events"], 2)
        self.assertEqual(write_local_delta(self.root / "bronze", groups)["online_sale_events"], 0)

    def test_invalid_utf8_broker_bytes_are_reversible(self):
        import base64

        row = broker_record(b"\xff\x00", "pos", 0, 1, "epoch")
        self.assertEqual(base64.b64decode(row["raw_payload"].removeprefix("base64:")), b"\xff\x00")

    def test_cdc_routes_balance_and_movement_to_separate_raw_tables(self):
        folder = self.root / "input"
        publish(
            folder,
            {
                "inventory_cdc_changes": [
                    {"capture_instance": "dbo_inventory_balance", "record_kind": "SNAPSHOT"},
                    {"capture_instance": "dbo_inventory_movement", "record_kind": "CHANGE"},
                ]
            },
            {},
        )
        groups = delivery_records(folder, "cdc", "epoch")
        self.assertEqual(set(groups), {"inventory_balance_cdc", "inventory_movement_cdc"})

    def test_api_keeps_http_error_attempt_and_success_body(self):
        calls = []
        waits = []

        def opener(request, timeout):
            calls.append(request)
            if len(calls) == 1:
                raise HTTPError(
                    request.full_url, 503, "busy", {"Retry-After": "1"}, io.BytesIO(b"busy")
                )
            return Response(b'{"product":{"code":"12345678"}}')

        rows = fetch_json(
            "https://world.openfoodfacts.org/test", "PS07test", opener=opener, sleeper=waits.append
        )
        self.assertEqual([r["http_status"] for r in rows], [503, 200])
        self.assertEqual(rows[0]["body_text"], "busy")
        self.assertGreaterEqual(waits[0], 5)

    def test_adls_stage_then_ready_publication_and_replay(self):
        folder = self.root / "input"
        publish(folder, {"api_product_responses": [{"body_text": "raw"}]}, {})
        remote = FakeAdls()
        result = upload_delivery(folder, remote, "retail/dev", "api")
        self.assertIn(result["path"], remote.dirs)
        self.assertFalse(result["already_published"])
        second = upload_delivery(folder, remote, "retail/dev", "api")
        self.assertTrue(second["already_published"])

    def test_failed_adls_upload_does_not_expose_ready_directory(self):
        folder = self.root / "input"
        publish(folder, {"store_sale_lines": [{"sale_id": "A"}]}, {})
        remote = FakeAdls(fail_after=1)
        with self.assertRaises(OSError):
            upload_delivery(folder, remote, "retail/dev", "batch")
        self.assertFalse(any("/ready/" in name for name in remote.dirs))

    def test_adls_replay_detects_published_file_corruption(self):
        folder = self.root / "input"
        publish(folder, {"store_sale_lines": [{"sale_id": "A"}]}, {})
        remote = FakeAdls()
        result = upload_delivery(folder, remote, "retail/dev", "batch")
        remote.files[result["path"] + "/store_sale_lines.ndjson"] = b"corrupt"
        with self.assertRaises(ValueError):
            upload_delivery(folder, remote, "retail/dev", "batch")
