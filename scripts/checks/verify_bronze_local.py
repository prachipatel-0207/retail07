"""Local Delta acceptance using real SQL exports, REST responses and transport fixtures."""

import hashlib
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

from deltalake import DeltaTable

from retail.api_source import fetch_loyalty, replay_product_cache
from retail.bronze import COLUMNS, broker_record, delivery_records, write_local_delta
from retail.loyalty_api import handler
from retail.sources import connect_source, load_source_config


def main():
    root = Path("generated/bronze-acceptance-v1")
    cfg = load_source_config("archive/pre-isolation-20261123-v1/source.local.json")
    cache = root / "api-cache"
    if not cache.exists():
        replay_product_cache(
            r"C:\ps-07-final\02_data\api\products\product_candidate_validation_raw.jsonl", cache
        )
    loyalty = root / "api-loyalty"
    if not loyalty.exists():
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler(cfg))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            result = fetch_loyalty(
                f"http://127.0.0.1:{server.server_port}",
                loyalty,
                opener=build_opener(ProxyHandler({})).open,
            )
            assert result["metadata"]["status"] == "SUCCEEDED"
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    paths = [
        (cache, "api"),
        (loyalty, "api"),
        (root / "store-batch", "batch"),
        (root / "related", "batch"),
        (root / "cdc-bootstrap", "cdc"),
    ]
    for manifest in (root / "cdc-increments").rglob("manifest.json"):
        paths.append((manifest.parent, "cdc"))
    for extra, kind in [
        ("api-live", "api"),
        ("store-batch-nov3", "batch"),
        ("related-current", "batch"),
        ("initial-masters", "batch"),
    ]:
        if (root / extra / "manifest.json").exists():
            paths.append((root / extra, kind))
    counts = {}
    for path, kind in paths:
        groups = delivery_records(path, kind, cfg["source_epoch"])
        added = write_local_delta(root / "delta", groups)
        for table, count in added.items():
            counts[table] = counts.get(table, 0) + count
        assert all(n == 0 for n in write_local_delta(root / "delta", groups).values())
    with connect_source(cfg) as source:
        pending = source.pending_online_events(1000)
        assert pending
        # No Event Hubs resource exists yet. Use explicit local offset fixtures with real
        # SQL outbox bodies; never mark these rows as cloud-published.
        messages = [
            broker_record(
                row["payload_json"].encode(), "local-pos-fixture", 0, i, cfg["source_epoch"]
            )
            for i, row in enumerate(pending)
        ]
        messages.append(
            broker_record(
                pending[0]["payload_json"].encode(),
                "local-pos-fixture",
                0,
                len(messages),
                cfg["source_epoch"],
            )
        )
        messages.append(
            broker_record(b'{"broken"', "local-pos-fixture", 0, len(messages), cfg["source_epoch"])
        )
        messages.append(
            broker_record(b"\xff", "local-pos-fixture", 0, len(messages), cfg["source_epoch"])
        )
        assert (
            source._rows("SELECT COUNT(*) n FROM dbo.event_outbox WHERE published_at IS NOT NULL")[
                0
            ]["n"]
            == 0
        )
    groups = {"online_sale_events": messages}
    write_local_delta(root / "delta", groups)
    assert write_local_delta(root / "delta", groups)["online_sale_events"] == 0
    faults = root / "bad-delivery"
    if not faults.exists():
        faults.mkdir()
        content = b'{"quantity":-7,"product_id":null}\n{"malformed"\n'
        (faults / "store_sale_lines.ndjson").write_bytes(content)
        (faults / "manifest.json").write_text(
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
    write_local_delta(root / "delta", delivery_records(faults, "batch", cfg["source_epoch"]))
    totals = {}
    kinds = set()
    bad = 0
    for path in sorted((root / "delta").iterdir()):
        if not (path / "_delta_log").exists():
            continue
        table = DeltaTable(str(path))
        assert set(table.schema().to_arrow().names) == set(COLUMNS)
        rows = table.to_pyarrow_table(columns=["_source_type", "_parse_error"]).to_pylist()
        totals[path.name] = len(rows)
        kinds.update(r["_source_type"] for r in rows)
        bad += sum(r["_parse_error"] is not None for r in rows)
    assert kinds == {"api", "batch", "stream", "cdc"}
    assert bad >= 3
    report = {
        "delta_tables": totals,
        "raw_rows": sum(totals.values()),
        "source_types": sorted(kinds),
        "parse_failures_preserved": bad,
        "replay": "ZERO_ADDITIONAL_ROWS",
        "api": "REAL_LOYALTY_HTTP_PLUS_PUBLIC_OFF_HTTP_AND_CACHED_RESPONSES",
        "cdc": "REAL_SQL_NATIVE_SNAPSHOT_AND_CAPTURED_IUD",
        "stream": "LOCAL_OFFSET_FIXTURE_FROM_REAL_SQL_OUTBOX_NOT_LIVE_EVENT_HUBS",
        "azure_deployment": "NOT_RUN_NO_AZURE_ACCOUNT_OR_RESOURCES",
    }
    (root / "bronze-report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
