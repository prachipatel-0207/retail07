"""Verify stopped local scheduler source/queue/Delta reconciliation and replay."""

import argparse
import json
from collections import Counter
from pathlib import Path

from deltalake import DeltaTable

from retail.local_runtime import IST, closed_day, ingest_ready
from retail.local_state import Broker, State, writer_lock
from retail.local_workflow import read_json
from retail.sources import connect_source, load_source_config


def payloads(root, table):
    dataset = DeltaTable(str(root / "bronze" / table)).to_pyarrow_dataset()
    for batch in dataset.to_batches(columns=["raw_payload", "_topic", "_offset"]):
        for row in batch.to_pylist():
            yield json.loads(row["raw_payload"]), row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="test")
    args = parser.parse_args()
    root = Path("data").resolve()
    config = load_source_config("conf/source.local.json")
    summary = read_json(root / "state/runtime/status.json")
    assert summary["status"] == "STOPPED" and not summary["fatal"]
    assert summary["profile"] == args.profile, "Verify the most recently stopped profile"
    state = State(root / "state/runtime" / (args.profile + ".sqlite"))
    tasks = {r["name"]: r for r in state.tasks()}
    assert all(r["successes"] and r["failures"] == 0 for r in tasks.values())
    with state.db() as db:
        histories = [dict(r) for r in db.execute("SELECT * FROM history ORDER BY name,sequence")]
        daily = [dict(r) for r in db.execute("SELECT * FROM batches ORDER BY business_date")]
    ids = set()
    for channel in ["online", "offline"]:
        history = [r for r in histories if r["name"] == channel]
        assert [r["sequence"] for r in history] == list(range(len(history)))
        ids.update(json.loads(r["result"])["sale_id"] for r in history)
        assert len(history) >= 3
    online_finishes = [r["finished"] for r in histories if r["name"] == "online"]
    gaps = [b - a for a, b in zip(online_finishes, online_finishes[1:])]
    assert min(gaps) >= 0.1 and max(gaps) - min(gaps) > 0.05
    with connect_source(config) as source:
        source_state = source.files.snapshot()
        headers = {
            r["header"]["sale_id"]: {
                **r["header"],
                "business_date": __import__("datetime").date.fromisoformat(
                    r["header"]["business_date"]
                ),
            }
            for r in source_state["sales"].values()
            if r["header"]["sale_id"] in ids
        }
        source_lines = [
            line
            for r in source_state["sales"].values()
            for line in r["lines"]
            if line["sale_id"] in ids
        ]
        assert (
            len(headers) == len(ids) == tasks["online"]["successes"] + tasks["offline"]["successes"]
        )
        assert (
            source._rows("""SELECT COUNT(*) n FROM dbo.inventory_balance b
          LEFT JOIN (SELECT location_id,product_id,SUM(signed_qty) q FROM dbo.inventory_movement
          GROUP BY location_id,product_id) m ON m.location_id=b.location_id AND m.product_id=b.product_id
          WHERE b.on_hand_qty<>COALESCE(m.q,0);""")[0]["n"]
            == 0
        )
        for member in source_state["masters"]["memberships"]:
            assert member["points_balance"] == sum(
                r["points_delta"]
                for r in source_state["loyalty_ledger"]
                if r["membership_id"] == member["membership_id"]
            )
    online_expected = {
        (r["sale_id"], r["line_no"])
        for r in source_lines
        if headers[r["sale_id"]]["channel"] == "ONLINE"
    }
    online_actual = Counter(
        (b["sale_id"], b["line_no"])
        for b, meta in payloads(root, "online_sale_events")
        if b["sale_id"] in ids
    )
    assert set(online_actual) == online_expected and all(n == 1 for n in online_actual.values())
    settings = read_json(f"conf/scheduler.{args.profile}.json")
    from datetime import datetime

    cutoff = closed_day(
        datetime.fromisoformat(summary["business_time"].replace("Z", "+00:00")),
        settings["daily_export_time"],
    )
    offline_expected = {
        (r["sale_id"], r["line_no"])
        for r in source_lines
        if headers[r["sale_id"]]["channel"] == "STORE"
        and headers[r["sale_id"]]["business_date"] <= cutoff
    }
    offline_actual = {
        (b["sale_id"], b["line_no"])
        for b, meta in payloads(root, "store_sale_lines")
        if b["sale_id"] in ids
    }
    assert offline_expected and offline_actual == offline_expected
    movements = {}
    for body, meta in payloads(root, "inventory_movement_cdc"):
        raw = body["raw_payload"]
        if body["record_kind"] == "CHANGE" and raw.get("sale_id") in ids:
            assert raw["__$operation"] == 2 and raw["movement_type"] == "SALE_ISSUE"
            movements[(raw["__$start_lsn"], raw["location_id"], raw["product_id"])] = raw
    assert len(movements) == len(source_lines)
    images = {}
    for body, meta in payloads(root, "inventory_balance_cdc"):
        raw = body["raw_payload"]
        if body["record_kind"] == "CHANGE":
            key = (raw["__$start_lsn"], raw["location_id"], raw["product_id"])
            if key in movements:
                images.setdefault(key, {})[raw["__$operation"]] = raw["on_hand_qty"]
    assert len(images) == len(movements)
    for key, pair in images.items():
        assert set(pair) == {3, 4}
        assert pair[4] == pair[3] + movements[key]["signed_qty"]
    broker = Broker(
        root / "landing/stream/local-broker.sqlite", read_json(root / "state/dataset.json")
    )
    assert broker.stats()["messages"] == broker.stats()["next_offset"]
    with writer_lock(root):
        replay = ingest_ready(root, config, broker)
    assert replay["total_inserted"] == 0
    report = {
        "profile": args.profile,
        "status": "PASSED",
        "source_orders": len(ids),
        "online_orders": tasks["online"]["successes"],
        "offline_orders": tasks["offline"]["successes"],
        "online_lines_in_bronze": len(online_expected),
        "closed_day_offline_lines_in_bronze": len(offline_expected),
        "offline_current_day_lines_waiting_for_daily_export": len(source_lines)
        - len(online_expected)
        - len(offline_expected),
        "cdc_sale_movements": len(movements),
        "cdc_update_before_after_images": 2 * len(images),
        "api_loyalty_collections": tasks["loyalty_api"]["successes"],
        "product_api_collections": tasks["product_api"]["successes"],
        "cdc_polls": tasks["cdc"]["successes"],
        "bronze_ingestion_cycles": tasks["ingest"]["successes"],
        "daily_exports": daily,
        "broker": broker.stats(),
        "replay_new_rows": replay["total_inserted"],
        "inventory_and_loyalty_reconcile": True,
        "real_random_interval_gaps_verified": True,
        "clock_mode": "ACCELERATED_TEST" if summary["clock_rate"] != 1 else "REAL_TIME",
        "time_zone": str(IST),
        "stream_transport": "DURABLE_LOCAL_SQLITE_QUEUE_NOT_EVENT_HUBS",
    }
    (root / "state/runtime/verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
