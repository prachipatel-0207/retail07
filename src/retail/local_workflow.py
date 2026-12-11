"""One local learning workflow: generate -> inspect -> ingest -> query.

Python files own retail source records; SQL owns inventory. Delta is real local storage, and local stream
messages are explicitly transport fixtures until Event Hubs is configured.
"""

import argparse
import json
import re
import sqlite3
import threading
import time
from datetime import timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

from retail.api_source import fetch_loyalty, fetch_products
from retail.bronze import broker_record, delivery_records, write_local_delta
from retail.business import RetailBusiness, instant
from retail.cdc_pipeline import bootstrap, poll, save_state
from retail.delivery import publish, verify
from retail.loyalty_api import handler
from retail.pipeline_cli import related_export
from retail.simulator import simulate
from retail.source_delivery import _pending_online, export_store_batch
from retail.sources import connect_source, load_source_config
from retail.validation import ContractError


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def dataset_scope(root, config, create=False):
    """Bind one output tree to exactly one operational database incarnation."""
    root = Path(root)
    identity = {key: config[key] for key in ["database", "source_system", "source_epoch"]}
    marker = root / "state/dataset.json"
    if marker.exists():
        if read_json(marker) != identity:
            raise ContractError(
                "Data folder belongs to another database/source epoch; refusing to mix datasets"
            )
    elif not create:
        raise ContractError("Data folder has no source identity. Generate a new run first.")
    else:
        if list((root / "landing").rglob("manifest.json")) or table_paths(root):
            raise ContractError(
                "Unregistered existing deliveries/tables must be archived before creating a clean dataset"
            )
        save_state(marker, identity)
    return identity


def rows(path):
    with Path(path).open(encoding="utf-8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def run_path(root, run_id):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,23}", run_id):
        raise ContractError("RunId must be 1-24 letters, digits, underscores or hyphens")
    return Path(root) / "state/runs" / f"{run_id}.json"


def current_run(root, run_id=None):
    root = Path(root)
    if run_id is None:
        active = root / "state/active.json"
        if not active.exists():
            raise ContractError("Generate a run first: .\\run.ps1 generate -RunId demo001")
        run_id = read_json(active)["run_id"]
    path = run_path(root, run_id)
    if not path.exists():
        raise ContractError(f"Unknown run: {run_id}")
    return read_json(path)


def ensure_delivery(path, make):
    path = Path(path)
    if path.exists():
        return verify(path, parse_json=False)
    return make()


def capture_loyalty(config, output):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(config))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        return fetch_loyalty(
            f"http://127.0.0.1:{server.server_port}",
            output,
            opener=build_opener(ProxyHandler({})).open,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def cached_products(cache, output):
    verify(cache)
    return publish(
        output,
        {"api_product_responses": list(rows(Path(cache) / "api_product_responses.ndjson"))},
        {
            "kind": "CACHED_REST_RESPONSES",
            "live_calls": 0,
            "note": "Saved Open Food Facts responses; use -LiveApi for a new public HTTP call",
        },
    )


def wait_for_movements(source, sale_ids, expected, timeout=45):
    deadline = time.monotonic() + timeout
    while True:
        count = source._rows(
            "SELECT COUNT_BIG(*) n FROM cdc.dbo_inventory_movement_CT "
            f"WHERE __$operation=2 AND sale_id IN ({','.join('?' for _ in sale_ids)});",
            *sale_ids,
        )[0]["n"]
        source.connection.commit()
        if count >= expected:
            return
        if time.monotonic() >= deadline:
            raise ContractError(
                "Native CDC has not captured this run's sales yet. Check SQL Agent, then rerun the SAME RunId."
            )
        time.sleep(1)


def generate(root, config, workflow, run_id, baskets=6, start_at=None, seed=7, live_api=False):
    root = Path(root).resolve()
    path = run_path(root, run_id)
    dataset_scope(root, config, create=True)
    if not 2 <= baskets <= 50:
        raise ContractError("Use 2-50 baskets for the local learning flow (both channels required)")
    existing = read_json(path) if path.exists() else None
    if existing:
        wanted = {"baskets": baskets, "seed": seed, "live_api": live_api}
        if (
            any(existing[key] != value for key, value in wanted.items())
            or (start_at and instant(existing["start_at"]) != instant(start_at))
            or existing["source_epoch"] != config["source_epoch"]
        ):
            raise ContractError("This RunId already has different settings. Use a new RunId.")
        save_state(root / "state/active.json", {"run_id": run_id})
        if existing["status"] == "GENERATED":
            print(f"Run {run_id} is already generated; no new purchases or deliveries created.")
            return {"already_generated": True, **existing}
        start_at = existing["start_at"]
    with connect_source(config) as source:
        business = RetailBusiness(source, config)
        business.setup()
        business.epoch()
        source.connection.commit()
        if not start_at:
            dates = [
                instant(r["header"]["sale_ts"]) for r in source.files.snapshot()["sales"].values()
            ]
            latest = max(dates) if dates else None
            start_at = (
                (latest + timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
                if latest
                else instant("2026-11-02T10:00:00Z")
            ).isoformat() + "Z"
        begin = instant(start_at)
        end = begin + timedelta(minutes=baskets - 1)
        dates = sorted(
            {
                (begin + timedelta(hours=5, minutes=30)).date().isoformat(),
                (end + timedelta(hours=5, minutes=30)).date().isoformat(),
            }
        )
        # Bound the offline export to one simulated local business day.
        if len(dates) != 1:
            raise ContractError(
                "Choose StartAt so this short run stays within one India business day"
            )
        plan = existing or {
            "run_id": run_id,
            "source_epoch": config["source_epoch"],
            "baskets": baskets,
            "seed": seed,
            "start_at": start_at,
            "business_date": dates[0],
            "live_api": live_api,
            "status": "GENERATING",
        }
        save_state(path, plan)
        save_state(root / "state/active.json", {"run_id": run_id})
        cdc_root = root / "landing/cdc"
        print("[1/4] Establishing/reusing the native SQL CDC snapshot and cursor...", flush=True)
        bootstrap(source, config, cdc_root / "bootstrap", root / "state/cdc.json")
        print(
            f"[2/4] Creating {baskets} source baskets; exporting STORE batch and ONLINE messages...",
            flush=True,
        )
        result = simulate(business, f"flow-{run_id}", baskets, start_at, seed)
        sales = result["source_results"]
        plan["sale_ids"] = [r["sale_id"] for r in sales]
        plan["sale_lines"] = sum(r["lines"] for r in sales)
        save_state(path, plan)
        batch = root / "landing/batch" / run_id
        # Offline deliveries contain the complete day, as a real daily POS export does.
        ensure_delivery(
            batch / "sales", lambda: export_store_batch(source, config, dates[0], batch / "sales")
        )
        ensure_delivery(batch / "reference", lambda: related_export(source, batch / "reference"))
        stream = root / "landing/stream" / run_id
        online_ids = {r["sale_id"] for r in sales if r["channel"] == "ONLINE"}
        if not stream.exists():
            events = [
                e for e in _pending_online(source, config, 10000) if e["sale_id"] in online_ids
            ]
            if len(events) != sum(r["lines"] for r in sales if r["channel"] == "ONLINE"):
                raise ContractError(
                    "Cannot find all this run's ONLINE outbox messages within the preview limit"
                )
            publish(
                stream,
                {"online_sale_events": events},
                {
                    "kind": "LOCAL_STREAM_TRANSPORT_FIXTURE",
                    "source_epoch": config["source_epoch"],
                    "topic": f"pos-local-{run_id}",
                    "partition": 0,
                    "first_offset": 0,
                    "events_sent": 0,
                    "outbox_acknowledged": False,
                },
            )
        verify(stream)
        print(
            "[3/4] Waiting for native inventory CDC, then spooling committed changes...", flush=True
        )
        wait_for_movements(source, plan["sale_ids"], plan["sale_lines"])
        poll(source, config, cdc_root / "changes", root / "state/cdc.json")
    print("[4/4] Capturing product responses and calling the local loyalty REST API...", flush=True)
    api = root / "landing/api" / run_id
    product_manifest = ensure_delivery(
        api / "products",
        lambda: (
            fetch_products(workflow["product_barcodes"], api / "products")
            if live_api
            else cached_products(workflow["product_cache_delivery"], api / "products")
        ),
    )
    loyalty_manifest = ensure_delivery(
        api / "loyalty", lambda: capture_loyalty(config, api / "loyalty")
    )
    plan["api_status"] = {
        "products": product_manifest["metadata"].get("status", "CACHED_RESPONSE_REPLAY"),
        "loyalty": loyalty_manifest["metadata"]["status"],
    }
    plan["status"] = "GENERATED"
    save_state(path, plan)
    inspect(root, run_id)
    return plan


def selected_deliveries(root, plan):
    root = Path(root)
    run_id = plan["run_id"]
    for kind in ["api", "batch"]:
        for path in sorted((root / "landing" / kind / run_id).glob("*/manifest.json")):
            yield kind, path.parent
    # All spooled intervals are durable and can be retried even if a prior ingest failed.
    for path in sorted((root / "landing/cdc").rglob("manifest.json")):
        if not any(p.startswith(".") for p in path.relative_to(root).parts):
            yield "cdc", path.parent
    yield "stream", root / "landing/stream" / run_id


def inspect(root, run_id=None):
    root = Path(root)
    plan = current_run(root, run_id)
    preview = root / "preview" / plan["run_id"]
    preview.mkdir(parents=True, exist_ok=True)
    summary = []
    for kind, folder in selected_deliveries(root, plan):
        manifest = verify(folder, parse_json=False)
        for item in manifest["files"]:
            summary.append(
                {
                    "source": kind,
                    "records": item["row_count"],
                    "file": str((folder / item["path"]).resolve()),
                }
            )
            # One readable example per source/entity, without rewriting raw deliveries.
            if item["row_count"]:
                first = next(rows(folder / item["path"]))
                label = folder.relative_to(root / "landing").as_posix().replace("/", "-")
                dest = preview / f"{label}-{Path(item['path']).stem}.json"
                dest.write_text(
                    json.dumps(first, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
                )
    save_state(preview / "files.json", {"run": plan, "files": summary})
    print(f"Run {plan['run_id']}: {plan['status']}. Readable examples: {preview.resolve()}")
    for kind in ["api", "batch", "stream", "cdc"]:
        group = [r for r in summary if r["source"] == kind]
        print(f"  {kind:6} {sum(r['records'] for r in group):>7} records in {len(group)} files")
    print(
        "Stream mode: local outbox transport fixture, no Event Hubs sends or SQL acknowledgments."
    )
    if "api_status" in plan:
        print(f"API status: {json.dumps(plan['api_status'])}")
    return summary


def ingest(root, run_id=None):
    root = Path(root)
    plan = current_run(root, run_id)
    identity = read_json(root / "state/dataset.json")
    if plan["source_epoch"] != identity["source_epoch"]:
        raise ContractError("Run belongs to another source epoch")
    if plan["status"] != "GENERATED":
        raise ContractError(
            "Generation is incomplete. Rerun generate with the same settings first."
        )
    inserted = {}
    for kind, folder in selected_deliveries(root, plan):
        manifest = verify(folder, parse_json=False)
        delivered_epoch = manifest["metadata"].get("source_epoch")
        if delivered_epoch is not None and delivered_epoch != identity["source_epoch"]:
            raise ContractError("Delivery belongs to another source epoch")
        if kind == "stream":
            manifest = verify(folder)
            meta = manifest["metadata"]
            groups = {
                "online_sale_events": [
                    broker_record(
                        raw.encode("utf-8"),
                        meta["topic"],
                        meta["partition"],
                        offset,
                        plan["source_epoch"],
                    )
                    for offset, raw in enumerate(
                        (folder / "online_sale_events.ndjson")
                        .read_text(encoding="utf-8")
                        .split("\n")
                    )
                    if raw.strip()
                ]
            }
        else:
            groups = delivery_records(folder, kind, plan["source_epoch"])
        for records in groups.values():
            for record in records:
                try:
                    body = json.loads(record["raw_payload"])
                except ValueError:
                    continue  # Malformed records remain raw; no business filtering here.
                if (
                    isinstance(body, dict)
                    and body.get("source_epoch", identity["source_epoch"])
                    != identity["source_epoch"]
                ):
                    raise ContractError("Raw delivery contains another source epoch")
        for table, count in write_local_delta(root / "bronze", groups).items():
            inserted[table] = inserted.get(table, 0) + count
    save_state(
        root / "state" / f"last-ingest-{plan['run_id']}.json",
        {
            "run_id": plan["run_id"],
            "inserted": inserted,
            "bronze_root": str((root / "bronze").resolve()),
        },
    )
    print(json.dumps({"inserted_rows": sum(inserted.values()), "by_table": inserted}, indent=2))
    return inserted


def table_paths(root):
    return sorted(p for p in (Path(root) / "bronze").glob("*") if (p / "_delta_log").is_dir())


def tables(root):
    from retail.local_query import tables as preview_tables

    return preview_tables(root)


def query(root, sql):
    from retail.local_query import query as preview_query

    return preview_query(root, sql)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=[
            "generate",
            "inspect",
            "ingest",
            "tables",
            "query",
            "start",
            "status",
            "stop",
            "silver",
            "quality",
            "reprocess",
            "correct",
        ],
    )
    parser.add_argument("--root")
    parser.add_argument("--environment", choices=["dev", "qa", "prod"], default="dev")
    parser.add_argument("--config")
    parser.add_argument("--workflow")
    parser.add_argument("--run-id")
    parser.add_argument("--baskets", type=int, default=6)
    parser.add_argument("--start-at")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--live-api", action="store_true")
    parser.add_argument("--sql")
    parser.add_argument("--file")
    parser.add_argument("--profile", choices=["local", "test"], default="local")
    parser.add_argument("--duration", type=int, default=0)
    parser.add_argument("--quarantine-id")
    parser.add_argument("--correction-file")
    parser.add_argument("--reason")
    args = parser.parse_args(argv)
    from retail.environments import PROJECT, data_root, load_account, source_path

    account = load_account(args.environment, PROJECT)
    if args.environment == "prod":
        raise ContractError(
            "PROD local generation is disabled until an approved production rollout"
        )
    args.root = args.root or str(data_root(PROJECT, account))
    args.config = args.config or str(source_path(PROJECT, account))
    args.workflow = args.workflow or str(
        PROJECT
        / "conf"
        / ("workflow.local.json" if args.environment == "dev" else "workflow.qa.json")
    )
    try:
        config = load_source_config(args.config)
        if args.action != "generate":
            dataset_scope(args.root, config)
        if args.action in {"silver", "reprocess", "quality", "correct"}:
            from retail.silver_store import Quarantine, build_silver, quality, recover_quarantine

            if args.action in {"silver", "reprocess"}:
                report = build_silver(args.root, config, read_json("conf/silver.local.json"))
                print(
                    json.dumps(
                        {
                            "generation": report["generation"],
                            "table_rows": report["table_rows"],
                            "quarantine_by_rule": report["quarantine_by_rule"],
                        },
                        indent=2,
                    )
                )
            elif args.action == "quality":
                print(json.dumps(quality(args.root), indent=2))
            else:
                if not args.quarantine_id or not args.correction_file or not args.reason:
                    raise ContractError(
                        "correct requires -QuarantineId, -CorrectionFile and -Reason"
                    )
                from retail.local_state import writer_lock

                with writer_lock(args.root, "silver.lock"):
                    ledger = Quarantine(args.root)
                    recover_quarantine(args.root, ledger)
                    correction = ledger.correct(
                        args.quarantine_id, read_json(args.correction_file), args.reason
                    )
                print(json.dumps({"correction_id": correction, "next": "run.ps1 reprocess"}))
        elif args.action in {"start", "status", "stop"}:
            from retail.local_runtime import Runtime, status, stop

            if args.action == "start":
                settings = read_json(f"conf/scheduler.{args.profile}.json")
                if args.live_api:
                    settings["product_api_mode"] = "live"
                Runtime(
                    args.root,
                    config,
                    read_json(args.workflow),
                    settings,
                    args.profile,
                ).run(args.duration)
            elif args.action == "status":
                status(args.root)
            else:
                stop(args.root)
        elif args.action == "generate":
            if not args.run_id:
                raise ContractError("generate requires -RunId, for example demo001")
            from retail.local_state import writer_lock

            with writer_lock(args.root):
                generate(
                    args.root,
                    config,
                    read_json(args.workflow),
                    args.run_id,
                    args.baskets,
                    args.start_at,
                    args.seed,
                    args.live_api,
                )
        elif args.action == "inspect":
            if args.run_id is None and (Path(args.root) / "state/runtime/status.json").exists():
                from retail.local_runtime import inspect_runtime

                inspect_runtime(args.root, config)
            else:
                inspect(args.root, args.run_id)
        elif args.action == "ingest":
            from retail.local_runtime import ingest_ready
            from retail.local_state import Broker, writer_lock

            with writer_lock(args.root):
                if args.run_id:
                    ingest(args.root, args.run_id)
                broker_path = Path(args.root) / "landing/stream/local-broker.sqlite"
                broker = (
                    Broker(broker_path, read_json(Path(args.root) / "state/dataset.json"))
                    if broker_path.exists()
                    else None
                )
                print(json.dumps(ingest_ready(args.root, config, broker), indent=2))
        elif args.action == "tables":
            tables(args.root)
        else:
            if bool(args.sql) == bool(args.file):
                raise ContractError("query requires exactly one of -Sql or -File")
            query(args.root, Path(args.file).read_text(encoding="utf-8") if args.file else args.sql)
        return 0
    except (ValueError, OSError, sqlite3.Error) as error:
        print(f"ERROR: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
