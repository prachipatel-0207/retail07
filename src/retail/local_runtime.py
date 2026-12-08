"""Threaded local source scheduler with durable outbox and ingestion checkpoints."""

import hashlib
import json
import random
import re
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from datetime import time as day_time
from pathlib import Path

from retail.api_source import fetch_products
from retail.bronze import broker_record, delivery_records, write_local_delta
from retail.business import RetailBusiness
from retail.cdc_pipeline import bootstrap, poll, save_state
from retail.delivery import json_line, verify
from retail.local_state import Broker, State, signature, writer_lock
from retail.local_workflow import cached_products, capture_loyalty, dataset_scope, read_json, rows
from retail.pipeline_cli import related_export
from retail.source_delivery import _pending_online, export_store_batch
from retail.sources import connect_source
from retail.validation import ContractError

IST = timezone(timedelta(hours=5, minutes=30))
JOBS = {
    "online",
    "offline",
    "publisher",
    "cdc",
    "ingest",
    "batch",
    "loyalty_api",
    "product_api",
    "stock",
}


def stamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def closed_day(now, export_time):
    local = now.astimezone(IST)
    return local.date() - timedelta(
        days=1 if local.time() >= day_time.fromisoformat(export_time) else 2
    )


def validate_settings(config):
    expected = {
        "seed",
        "online_interval_seconds",
        "offline_interval_seconds",
        "publisher_seconds",
        "cdc_seconds",
        "ingest_seconds",
        "batch_check_seconds",
        "daily_export_time",
        "loyalty_api_seconds",
        "product_api_seconds",
        "stock_seconds",
        "product_api_mode",
        "clock_rate",
    }
    if set(config) != expected:
        raise ContractError("Scheduler settings do not match the documented keys")
    for key in ["online_interval_seconds", "offline_interval_seconds"]:
        bounds = config[key]
        if (
            not isinstance(bounds, list)
            or len(bounds) != 2
            or not 0.1 <= bounds[0] <= bounds[1] <= 86400
        ):
            raise ContractError(
                "Sales intervals must be [minimum,maximum] between 0.1 and 86400 seconds"
            )
    for key in expected:
        if key.endswith("_seconds") and not key.endswith("interval_seconds"):
            if type(config[key]) not in {int, float} or not 0.1 <= config[key] <= 86400:
                raise ContractError("Polling intervals must be between 0.1 and 86400 seconds")
    day_time.fromisoformat(config["daily_export_time"])
    if config["product_api_mode"] not in {"cached", "live"} or config["clock_rate"] not in {1, 10}:
        raise ContractError(
            "Use cached/live product API mode and clock rate 1 (normal) or 10 (test)"
        )


def atomic_delivery(destination, make):
    destination = Path(destination)
    if destination.exists():
        return verify(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / (".pending-" + uuid.uuid4().hex)
    make(temporary)
    manifest = verify(temporary)
    temporary.rename(destination)
    return manifest


def publish_outbox(config, broker):
    with connect_source(config) as source:
        pending = source._rows(
            """SELECT TOP(1000) o.event_id,o.sale_id,o.sale_line_no,
            o.payload_json,o.schema_version,h.channel FROM dbo.event_outbox o
            JOIN dbo.sale_header h ON h.sale_id=o.sale_id
            WHERE o.published_at IS NULL AND o.event_type='ONLINE_SALE_LINE'
            AND NOT EXISTS(SELECT 1 FROM deployment.local_outbox_delivery d
              WHERE d.broker_id=? AND d.event_id=o.event_id)
            ORDER BY o.occurred_at,o.event_id;""",
            broker.id,
        )
        source.connection.commit()

        # Reuse the full wire-contract and outbox-parent checks.
        class Selected:
            def pending_online_events(self, limit):
                return pending[:limit]

        events = _pending_online(Selected(), config, 1000)
        for body in events:
            offset = broker.append(body["event_id"], json_line(body).strip().encode("utf-8"))
            # Queue commit happens FIRST. A crash before this receipt simply retries
            # append with the same event ID and receives the same durable offset.
            source.connection.execute(
                """IF NOT EXISTS(SELECT 1 FROM deployment.local_outbox_delivery
                WHERE broker_id=? AND event_id=?)
                INSERT deployment.local_outbox_delivery(broker_id,event_id,message_offset)
                VALUES(?,?,?);""",
                broker.id,
                body["event_id"],
                broker.id,
                body["event_id"],
                offset,
            )
            source.connection.commit()
    return {"published_local": len(events), "cloud_acknowledgments": 0}


def ingest_ready(root, config, broker=None):
    root = Path(root).resolve()
    identity = dataset_scope(root, config)
    receipts = State(root / "state/ingest.sqlite")
    inserted = {}
    for kind in ["api", "batch", "cdc", "stream"]:
        for manifest_path in sorted((root / "landing" / kind).rglob("manifest.json")):
            if any(p.startswith(".") for p in manifest_path.relative_to(root).parts):
                continue
            digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
            if receipts.file_seen(manifest_path, digest):
                continue
            manifest = verify(manifest_path.parent, parse_json=False)
            if (
                manifest["metadata"].get("source_epoch", identity["source_epoch"])
                != identity["source_epoch"]
            ):
                raise ContractError("Scheduled delivery belongs to another source epoch")
            if kind == "stream":
                meta = manifest["metadata"]
                groups = {
                    "online_sale_events": [
                        broker_record(
                            raw.encode("utf-8"),
                            meta["topic"],
                            meta["partition"],
                            offset,
                            config["source_epoch"],
                        )
                        for offset, raw in enumerate(
                            (manifest_path.parent / "online_sale_events.ndjson")
                            .read_text(encoding="utf-8")
                            .split("\n")
                        )
                        if raw.strip()
                    ]
                }
            else:
                groups = delivery_records(manifest_path.parent, kind, config["source_epoch"])
            for records in groups.values():
                for record in records:
                    try:
                        body = json.loads(record["raw_payload"])
                    except ValueError:
                        continue
                    if (
                        isinstance(body, dict)
                        and body.get("source_epoch", config["source_epoch"])
                        != config["source_epoch"]
                    ):
                        raise ContractError("Scheduled payload belongs to another source epoch")
            for table, count in write_local_delta(root / "bronze", groups).items():
                inserted[table] = inserted.get(table, 0) + count
            # Only acknowledge files after their Delta transactions commit.
            receipts.acknowledge_file(manifest_path, digest)
    if broker is not None:
        messages = broker.read()
        if messages:
            records = [
                broker_record(
                    bytes(r["body"]),
                    broker.topic,
                    0,
                    r["offset"],
                    config["source_epoch"],
                    "live-local",
                )
                for r in messages
            ]
            added = write_local_delta(root / "bronze", {"online_sale_events": records})
            inserted["online_sale_events"] = added["online_sale_events"]
            broker.acknowledge(messages[-1]["offset"] + 1)
    return {"inserted": inserted, "total_inserted": sum(inserted.values())}


class Runtime:
    def __init__(self, root, source_config, workflow, settings, profile="local"):
        validate_settings(settings)
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,24}", profile):
            raise ContractError("Invalid scheduler profile")
        self.root = Path(root).resolve()
        self.source_config, self.workflow, self.settings, self.profile = (
            source_config,
            workflow,
            settings,
            profile,
        )
        identity = dataset_scope(self.root, source_config, create=True)
        self.state = State(self.root / "state/runtime" / (profile + ".sqlite"))
        self.broker = Broker(self.root / "landing/stream/local-broker.sqlite", identity)
        self.stop_event = threading.Event()
        self.fatal = []
        self.clock = self.state.meta("clock")
        if self.clock and self.clock["rate"] != settings["clock_rate"]:
            raise ContractError("Cannot change an existing profile's clock rate")

    def now(self):
        if self.clock["rate"] == 1:
            return datetime.now(timezone.utc)
        if self.clock.get("paused"):
            return datetime.fromisoformat(self.clock["origin"])
        return datetime.fromisoformat(self.clock["origin"]) + timedelta(
            seconds=(time.time() - self.clock["wall_origin"]) * self.clock["rate"]
        )

    def setup(self):
        with connect_source(self.source_config) as source:
            business = RetailBusiness(source, self.source_config)
            business.setup()
            business.epoch()
            source.connection.execute("""IF OBJECT_ID('deployment.local_outbox_delivery','U') IS NULL
                CREATE TABLE deployment.local_outbox_delivery(
                  broker_id varchar(32) NOT NULL,event_id varchar(80) NOT NULL,message_offset bigint NOT NULL,
                  delivered_at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                  PRIMARY KEY(broker_id,event_id),FOREIGN KEY(event_id) REFERENCES dbo.event_outbox(event_id));""")
            source.connection.commit()
            if not self.clock:
                origin = datetime.now(timezone.utc)
                if self.settings["clock_rate"] != 1:
                    latest = source._rows("SELECT MAX(sale_ts) latest FROM dbo.sale_header;")[0][
                        "latest"
                    ]
                    source.connection.commit()
                    day = (
                        latest.replace(tzinfo=timezone.utc).astimezone(IST).date()
                        if latest
                        else origin.astimezone(IST).date() - timedelta(days=3)
                    ) + timedelta(days=1)
                    origin = datetime.combine(day, day_time(23, 59), IST).astimezone(timezone.utc)
                    if (datetime.now(timezone.utc) - origin).total_seconds() < 86400:
                        raise ContractError(
                            "Accelerated test needs a seeded simulation at least two days behind wall time. Use the normal local profile instead."
                        )
                self.clock = {
                    "rate": self.settings["clock_rate"],
                    "origin": origin.isoformat(),
                    "wall_origin": time.time(),
                }
                self.state.set_meta("clock", self.clock)
            elif self.clock.get("paused"):
                self.clock = dict(self.clock, wall_origin=time.time(), paused=False)
                self.state.set_meta("clock", self.clock)
            bootstrap(
                source,
                self.source_config,
                self.root / "landing/cdc/bootstrap",
                self.root / "state/cdc.json",
            )

    def random(self, job, sequence):
        key = f"{self.profile}:{job}:{sequence}:{self.settings['seed']}"
        return random.Random(int(hashlib.sha256(key.encode()).hexdigest(), 16))

    def interval(self, job, sequence):
        if job in {"online", "offline"}:
            return self.random(job, sequence).uniform(*self.settings[job + "_interval_seconds"])
        key = {
            "batch": "batch_check",
            "loyalty_api": "loyalty_api",
            "product_api": "product_api",
        }.get(job, job)
        return self.settings[key + "_seconds"]

    def plan(self, job, sequence):
        plan = {
            "job": job,
            "sequence": sequence,
            "when": stamp(self.now()),
            "request_id": f"live:{self.profile}:{job}:{sequence}",
        }
        if job in {"online", "offline"}:
            rng = self.random(job, sequence)
            with connect_source(self.source_config) as source:
                kind = "WAREHOUSE" if job == "online" else "STORE"
                places = source._rows(
                    "SELECT location_id FROM dbo.location WHERE is_active=1 AND location_type=? ORDER BY location_id",
                    kind,
                )
                plan["location"] = rng.choice(places)["location_id"]
                products = source._rows(
                    """SELECT p.product_id,b.on_hand_qty-b.reserved_qty available
                    FROM dbo.product p JOIN dbo.inventory_balance b ON b.product_id=p.product_id
                    WHERE p.is_active=1 AND b.location_id=? AND b.on_hand_qty>b.reserved_qty ORDER BY p.product_id""",
                    plan["location"],
                )
                if not products:
                    raise ContractError("No stock available at the chosen location")
                selected = rng.sample(products, min(len(products), rng.randint(1, 3)))
                plan["lines"] = [
                    {
                        "product_id": p["product_id"],
                        "quantity": rng.randint(1, min(3, p["available"])),
                    }
                    for p in selected
                ]
                customers = source._rows(
                    "SELECT customer_id FROM dbo.customer WHERE is_active=1 ORDER BY customer_id"
                )
                plan["customer_id"] = (
                    rng.choice(customers)["customer_id"]
                    if customers and rng.random() < 0.8
                    else None
                )
        if job == "product_api":
            plan["mode"] = self.settings["product_api_mode"]
        return plan

    def batch(self, when):
        cutoff = closed_day(
            datetime.fromisoformat(when.replace("Z", "+00:00")), self.settings["daily_export_time"]
        )
        exported = []
        with connect_source(self.source_config) as source:
            days = {
                r["business_date"].isoformat()
                for r in source._rows(
                    "SELECT DISTINCT business_date FROM dbo.sale_header WHERE channel='STORE' AND business_date<=?",
                    cutoff,
                )
            }
            source.connection.commit()
            days.add(cutoff.isoformat())  # Publish an explicit empty day when there are no sales.
            for day in sorted(days):
                lines = source.store_sale_lines(day)
                current = signature(lines)
                previous = self.state.batch(day)
                if previous and previous["signature"] == current:
                    continue
                revision = previous["revision"] + 1 if previous else 1
                dest = self.root / "landing/batch/scheduled" / day / f"r{revision:04}"
                atomic_delivery(
                    dest / "sales", lambda p: export_store_batch(source, self.source_config, day, p)
                )
                atomic_delivery(dest / "reference", lambda p: related_export(source, p))
                # A retry can find a previously published older snapshot: acknowledge
                # its actual content, then the next tick publishes any late correction.
                delivered = list(rows(dest / "sales/store_sale_lines.ndjson"))
                self.state.save_batch(day, revision, signature(delivered))
                exported.append({"date": day, "revision": revision, "lines": len(delivered)})
        return {"closed_through": cutoff.isoformat(), "exports": exported}

    def execute(self, plan):
        job = plan["job"]
        if job in {"online", "offline", "stock"}:
            with connect_source(self.source_config) as source:
                business = RetailBusiness(source, self.source_config)
                if job == "stock":
                    received = business.receive_due(plan["request_id"] + ":receive", plan["when"])
                    orders = business.replenish(plan["request_id"] + ":refill", plan["when"])
                    return {"received": received, "orders": orders}
                result = business.purchase(
                    plan["request_id"],
                    "ONLINE" if job == "online" else "STORE",
                    plan["location"],
                    plan["lines"],
                    plan["when"],
                    plan["customer_id"],
                )
                return {**result, "when": plan["when"]}
        if job == "publisher":
            return publish_outbox(self.source_config, self.broker)
        if job == "cdc":
            with connect_source(self.source_config) as source:
                return poll(
                    source,
                    self.source_config,
                    self.root / "landing/cdc/changes",
                    self.root / "state/cdc.json",
                )
        if job == "ingest":
            return ingest_ready(self.root, self.source_config, self.broker)
        if job == "batch":
            return self.batch(plan["when"])
        dest = self.root / "landing/api/scheduled" / self.profile / job / f"{plan['sequence']:08}"
        if job == "loyalty_api":
            manifest = atomic_delivery(dest, lambda p: capture_loyalty(self.source_config, p))
        else:
            manifest = atomic_delivery(
                dest,
                lambda p: (
                    fetch_products(self.workflow["product_barcodes"], p)
                    if plan["mode"] == "live"
                    else cached_products(self.workflow["product_cache_delivery"], p)
                ),
            )
        return {
            "status": manifest["metadata"].get("status", "CACHED_RESPONSE_REPLAY"),
            "records": sum(f["row_count"] for f in manifest["files"]),
        }

    def worker(self, job):
        initial = time.time() + (self.interval(job, 0) if job in {"online", "offline"} else 0)
        consecutive_errors = 0
        while not self.stop_event.is_set():
            task = self.state.task(job, initial)
            delay = task["next_due"] - time.time()
            if delay > 0:
                self.stop_event.wait(min(delay, 0.5))
                continue
            try:
                payload = (
                    json.loads(task["pending"])
                    if task["pending"]
                    else self.state.plan(job, self.plan(job, task["sequence"]))
                )
                result = self.execute(payload)
                self.state.complete(
                    job,
                    task["sequence"],
                    result,
                    time.time() + self.interval(job, task["sequence"] + 1),
                )
                consecutive_errors = 0
                print(f"[{job}] {json.dumps(result, default=str)}", flush=True)
            except Exception as error:
                consecutive_errors += 1
                self.state.failed(job, error)
                print(f"[{job}] RETRY: {type(error).__name__}: {error}", flush=True)
                if consecutive_errors >= 5:
                    self.fatal.append(job)
                    self.stop_event.set()

    def drain(self):
        while publish_outbox(self.source_config, self.broker)["published_local"]:
            pass
        # An asynchronously captured fence proves all earlier source commits have
        # been scanned, including the final purchases made just before shutdown.
        with connect_source(self.source_config) as source:
            fence = uuid.uuid4().hex
            source.connection.execute(
                "INSERT deployment.cdc_fence VALUES(?,SYSUTCDATETIME())", fence
            )
            source.connection.commit()
            deadline = time.monotonic() + 45
            while True:
                found = source._rows(
                    "SELECT TOP(1) __$start_lsn lsn FROM cdc.deployment_cdc_fence_CT WHERE fence_id=?",
                    fence,
                )
                source.connection.commit()
                if found:
                    break
                if time.monotonic() >= deadline:
                    raise ContractError(
                        "Shutdown CDC fence was not captured; restart after checking SQL Agent"
                    )
                time.sleep(0.5)
            poll(
                source,
                self.source_config,
                self.root / "landing/cdc/changes",
                self.root / "state/cdc.json",
            )
        self.batch(stamp(self.now()))
        result = ingest_ready(self.root, self.source_config, self.broker)
        while self.broker.read():
            result = ingest_ready(self.root, self.source_config, self.broker)
        return result

    def test_sources(self, test_id):
        """One explicit intraday test, without changing the daily schedule or clock."""
        if not re.fullmatch(r"[a-f0-9]{32}", test_id):
            raise ContractError("Invalid all-source test ID")
        with writer_lock(self.root):
            self.setup()
            path = self.root / "state/source-tests" / f"{test_id}.json"
            report = (
                read_json(path)
                if path.exists()
                else {
                    "test_id": test_id,
                    "mode": "TEST_INTRADAY_SNAPSHOT",
                    "plans": {},
                    "sales": {},
                }
            )
            if report.get("status") == "COMPLETE":
                return report
            for job in ("online", "offline"):
                if job not in report["plans"]:
                    plan = self.plan(job, 0)
                    plan["request_id"] = f"test:{test_id}:{job}"
                    report["plans"][job] = plan
                    save_state(path, report)  # Persist the exact purchase before its transaction.
                report["sales"][job] = self.execute(report["plans"][job])
                save_state(path, report)
            day = (
                datetime.fromisoformat(report["plans"]["offline"]["when"].replace("Z", "+00:00"))
                .astimezone(IST)
                .date()
                .isoformat()
            )
            batch = self.root / "landing/batch/scheduled" / day / ("rtest-" + test_id)
            with connect_source(self.source_config) as source:
                atomic_delivery(
                    batch / "sales",
                    lambda p: export_store_batch(
                        source, self.source_config, day, p, test_run_id=test_id
                    ),
                )
                atomic_delivery(batch / "reference", lambda p: related_export(source, p))
            api = self.root / "landing/api/scheduled" / self.profile
            product = api / "product_api" / ("test-" + test_id)
            loyalty = api / "loyalty_api" / ("test-" + test_id)
            atomic_delivery(
                product, lambda p: cached_products(self.workflow["product_cache_delivery"], p)
            )
            atomic_delivery(loyalty, lambda p: capture_loyalty(self.source_config, p))
            # Includes the native SQL CDC fence, outbox and local Bronze drain.
            report["drain"] = self.drain()
            report.update(
                status="COMPLETE",
                business_day=day,
                batch_folder=str(batch),
                api_folders=[str(product), str(loyalty)],
                product_mode="CACHED_RESPONSE_REPLAY",
                daily_schedule_changed=False,
            )
            save_state(path, report)
            return report

    def run(self, duration=0):
        if duration < 0:
            raise ContractError("DurationSeconds must be zero (until stopped) or positive")
        with writer_lock(self.root):
            self.setup()
            stop_file = self.root / "state/runtime/stop"
            stop_file.unlink(missing_ok=True)
            started = time.monotonic()
            threads = [
                threading.Thread(target=self.worker, args=(job,), name=job) for job in sorted(JOBS)
            ]
            for thread in threads:
                thread.start()
            status_file = self.root / "state/runtime/status.json"
            print(
                f"Local runner started: profile={self.profile}, clock_rate={self.clock['rate']}. Ctrl+C or run.ps1 stop to finish and drain.",
                flush=True,
            )
            try:
                while not self.stop_event.wait(0.5):
                    save_state(
                        status_file,
                        {
                            "status": "RUNNING",
                            "profile": self.profile,
                            "clock_rate": self.clock["rate"],
                            "business_time": stamp(self.now()),
                            "heartbeat": time.time(),
                            "broker": self.broker.stats(),
                        },
                    )
                    if stop_file.exists() or (duration and time.monotonic() - started >= duration):
                        break
            except KeyboardInterrupt:
                print("Stopping producers and draining committed deliveries...", flush=True)
            finally:
                self.stop_event.set()
                for thread in threads:
                    thread.join()
                try:
                    drain = self.drain()
                except Exception as error:
                    self.fatal.append(f"drain: {error}")
                    drain = {"error": str(error)}
                report = {
                    "status": "FAILED" if self.fatal else "STOPPED",
                    "profile": self.profile,
                    "clock_rate": self.clock["rate"],
                    "business_time": stamp(self.now()),
                    "heartbeat": time.time(),
                    "tasks": self.state.tasks(),
                    "broker": self.broker.stats(),
                    "drain": drain,
                    "fatal": self.fatal,
                }
                save_state(status_file, report)
                if self.clock["rate"] != 1:
                    self.clock = {
                        "rate": self.clock["rate"],
                        "origin": self.now().isoformat(),
                        "wall_origin": time.time(),
                        "paused": True,
                    }
                    self.state.set_meta("clock", self.clock)
                print(json.dumps(report, indent=2), flush=True)
            if self.fatal:
                raise ContractError(
                    "Runner stopped with errors; inspect data/state/runtime/status.json"
                )
            return report


def status(root):
    path = Path(root) / "state/runtime/status.json"
    if not path.exists():
        result = {"status": "NOT_STARTED"}
    else:
        result = read_json(path)
        task_path = Path(root) / "state/runtime" / (result["profile"] + ".sqlite")
        if task_path.exists():
            result["tasks"] = State(task_path).tasks()
        if result["status"] == "RUNNING" and time.time() - result["heartbeat"] > 60:
            result["status"] = "STALE_HEARTBEAT_CHECK_PROCESS"
    print(json.dumps(result, indent=2))
    return result


def inspect_runtime(root, config):
    root = Path(root).resolve()
    preview = root / "preview/live"
    preview.mkdir(parents=True, exist_ok=True)
    examples = {}
    specifications = {
        "offline-sale": ("batch", "store_sale_lines"),
        "product-api": ("api", "api_product_responses"),
        "loyalty-api": ("api", "api_customer_membership"),
        "inventory-balance-cdc": ("cdc", "inventory_cdc_changes"),
        "inventory-movement-cdc": ("cdc", "inventory_cdc_changes"),
    }
    for label, (kind, entity) in specifications.items():
        candidates = sorted(
            (root / "landing" / kind).rglob("manifest.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        for path in candidates:
            relative = path.relative_to(root)
            if any(p.startswith(".") for p in relative.parts):
                continue
            if label == "inventory-balance-cdc" and "dbo_inventory_balance" not in path.parts:
                continue
            if label == "inventory-movement-cdc" and "dbo_inventory_movement" not in path.parts:
                continue
            manifest = read_json(path)
            entry = next(
                (f for f in manifest["files"] if Path(f["path"]).stem == entity and f["row_count"]),
                None,
            )
            if not entry:
                continue
            verify(path.parent, parse_json=False)
            raw_lines = (path.parent / entry["path"]).read_text(encoding="utf-8").splitlines()
            sample = []
            for raw in raw_lines[: 2 if kind == "cdc" else 1]:
                try:
                    sample.append(json.loads(raw))
                except ValueError:
                    sample.append({"raw_payload": raw, "preview_parse_error": "MALFORMED_JSON"})
            dest = preview / ("latest-" + label + ".json")
            dest.write_text(
                json.dumps(sample if kind == "cdc" else sample[0], ensure_ascii=False, indent=2)
                + "\n",
                encoding="utf-8",
            )
            examples[label] = {
                "source_file": str(path.parent / entry["path"]),
                "records": entry["row_count"],
                "preview": str(dest),
            }
            break
    broker = Broker(root / "landing/stream/local-broker.sqlite", dataset_scope(root, config))
    with broker.state.db() as db:
        latest = db.execute(
            "SELECT offset,body FROM messages ORDER BY offset DESC LIMIT 1"
        ).fetchone()
    if latest:
        dest = preview / "latest-online-message.json"
        dest.write_text(
            json.dumps(
                {
                    "topic": broker.topic,
                    "offset": latest["offset"],
                    "payload": json.loads(bytes(latest["body"])),
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        examples["online-message"] = {"preview": str(dest), **broker.stats()}
    save_state(preview / "files.json", examples)
    print(f"Latest scheduled-source examples: {preview}")
    print(json.dumps(examples, indent=2))
    return examples


def stop(root):
    path = Path(root) / "state/runtime/stop"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("stop requested\n")
    print("Stop requested. The runner will finish its current work and drain committed deliveries.")
