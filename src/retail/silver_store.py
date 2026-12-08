"""Pinned Bronze reads, audited quarantine and atomic Silver publications."""

import json
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from retail.bronze import REFERENCE_TABLES
from retail.cdc_pipeline import save_state
from retail.local_state import State, writer_lock
from retail.local_workflow import dataset_scope, read_json
from retail.reference_files import read_reference_files
from retail.silver import Builder, canonical, digest, instant, iso
from retail.silver_schema import SCHEMAS, arrow_table, verify_model
from retail.validation import ContractError


class Quarantine:
    def __init__(self, root):
        self.state = State(Path(root) / "state/silver.sqlite")
        with self.state.db() as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS quarantine(id TEXT PRIMARY KEY,body TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS corrections(
                id TEXT PRIMARY KEY,quarantine_id TEXT NOT NULL,payload TEXT NOT NULL,
                reason TEXT NOT NULL,created_at TEXT NOT NULL);
            """)

    def rows(self):
        with self.state.db() as db:
            return {r["id"]: json.loads(r["body"]) for r in db.execute("SELECT * FROM quarantine")}

    def corrections(self):
        return {r["quarantine_id"]: r for r in self.correction_history()}

    def correction_history(self):
        with self.state.db() as db:
            rows = list(db.execute("SELECT * FROM corrections ORDER BY rowid"))
        return [dict(r) for r in rows]

    def sync(self, generation, rows):
        with self.state.db() as db:
            for row in rows:
                db.execute(
                    "INSERT OR REPLACE INTO quarantine VALUES(?,?)",
                    (row["quarantine_id"], canonical(row)),
                )
            db.execute(
                "INSERT OR REPLACE INTO meta VALUES('silver_generation',?)",
                (json.dumps(generation),),
            )

    def correct(self, quarantine_id, payload, reason):
        previous = self.rows().get(quarantine_id)
        validate_correction(previous, payload, reason)
        correction_id = uuid.uuid4().hex
        with self.state.db() as db:
            db.execute(
                "INSERT INTO corrections VALUES(?,?,?,?,?)",
                (
                    correction_id,
                    quarantine_id,
                    canonical(payload),
                    reason.strip(),
                    iso(datetime.now(timezone.utc)),
                ),
            )
        return correction_id


def validate_correction(previous, payload, reason):
    if not isinstance(payload, dict) or not reason.strip():
        raise ContractError("Correction must be a JSON object with a nonblank audit reason")
    if previous is None:
        raise ContractError("Unknown quarantine ID")
    old = json.loads(previous["candidate_payload"])
    keys = [
        "sale_id",
        "line_no",
        "revision",
        "event_id",
        "record_id",
        "capture_instance",
        "source_epoch",
        "source_system",
        "http_status",
        "capture_mode",
    ]
    for key in keys:
        if key in old and old.get(key) != payload.get(key):
            raise ContractError(f"Correction cannot change identity/observed field: {key}")
    if "raw_payload" in old:
        for key in ["location_id", "product_id", "__$start_lsn", "__$seqval", "__$operation"]:
            if old["raw_payload"].get(key) != payload.get("raw_payload", {}).get(key):
                raise ContractError("Correction cannot change a CDC identity or operation")
    if "original_capture" in old:
        old_capture, new_capture = old["original_capture"], payload.get("original_capture", {})
        if old_capture.get("barcode") != new_capture.get("barcode") or old_capture.get(
            "validation", {}
        ).get("http_status") != new_capture.get("validation", {}).get("http_status"):
            raise ContractError("Correction cannot falsify an API barcode or HTTP observation")


def published_path(root):
    root = Path(root).resolve()
    pointer = root / "state/silver-current.json"
    if not pointer.exists():
        return None
    metadata = read_json(pointer)
    if metadata["source_epoch"] != read_json(root / "state/dataset.json")["source_epoch"]:
        raise ContractError("Silver publication belongs to another source epoch")
    path = (root / "silver/generations" / metadata["generation"]).resolve()
    if (
        path.parent != (root / "silver/generations").resolve()
        or not (path / "manifest.json").exists()
    ):
        raise ContractError("Invalid or incomplete Silver publication")
    return path


def recover_quarantine(root, ledger):
    path = published_path(root)
    if path and ledger.state.meta("silver_generation") != path.name:
        ledger.sync(path.name, read_json(path / "quarantine-control.json"))


def read_bronze(root):
    import pyarrow as pa
    from deltalake import DeltaTable

    result, versions = {}, {}
    for path in sorted((Path(root) / "bronze").glob("*")):
        if path.name in REFERENCE_TABLES:
            continue  # Reference input is versioned files, not a physical Bronze table.
        if not (path / "_delta_log").is_dir():
            continue
        table = DeltaTable(str(path))  # This object pins a concrete Delta version.
        versions[path.name] = table.version()
        columns = [
            "_ingest_id",
            "raw_payload",
            "_ingested_at",
            "_source_type",
            "_source_system",
            "_source_epoch",
            "_batch_id",
            "_entity",
        ]
        data = table.to_pyarrow_dataset().to_table(columns=columns)
        # Convert timestamps vectorially; per-row Python timezone construction is
        # expensive on Windows and unnecessary for a UTC quality-gate timestamp.
        index = data.schema.get_field_index("_ingested_at")
        utc_text = data.column(index).cast(pa.timestamp("us")).cast(pa.string())
        data = data.set_column(index, "_ingested_at", utc_text)
        result[path.name] = data.to_pylist()
        for row in result[path.name]:
            row["_ingested_at"] += "Z"
    if not result:
        raise ContractError("No Bronze tables: ingest source deliveries first")
    return result, versions


def quarantine_rows(builder, previous, corrections, settings):
    now = builder.now
    result = dict(previous)
    for uid, node in builder.items.items():
        old = previous.get(uid)
        rule, reason = builder.outcomes[uid]
        if rule == "REJECTED_RECORD" and old:
            rule, reason = old["failed_rule"], old["failure_reason"]
        if rule is None and old is None:
            continue
        correction = corrections.get(uid)
        # An already recovered record that stays valid keeps its original audit
        # time. Only a new failure after recovery starts a new unresolved cycle.
        first = (
            old["first_seen"]
            if old and (old["status"] != "REPROCESSED" or rule is None)
            else iso(now)
        )
        start = (
            max(instant(first), instant(correction["created_at"])) if correction else instant(first)
        )
        if rule is None:
            status = "REPROCESSED"
        elif old and old["status"] == "REJECTED" and not correction:
            status = "REJECTED"
        else:
            status = (
                "REJECTED"
                if now - start >= timedelta(days=settings["quarantine_sla_days"])
                else "PENDING"
            )
        result[uid] = {
            "quarantine_id": uid,
            "bronze_table": node.table,
            "source_ingest_id": node.row["_ingest_id"],
            "child_key": node.child,
            "source_type": node.row["_source_type"],
            "source_system": node.row["_source_system"],
            "batch_id": node.row["_batch_id"],
            "original_raw_payload": node.row["raw_payload"],
            "candidate_payload": canonical(node.body),
            "failed_rule": rule or old["failed_rule"],
            "failure_reason": reason or old["failure_reason"],
            "status": status,
            "first_seen": first,
            "last_attempt": iso(now),
            "reprocess_attempts": (old["reprocess_attempts"] + 1) if old else 0,
            "correction_id": correction["id"] if correction else None,
            "resolved_at": (old.get("resolved_at") or iso(now))
            if status == "REPROCESSED"
            else None,
        }
    return sorted(result.values(), key=lambda r: r["quarantine_id"])


def evaluate_silver_inputs(bronze, config, settings, old, history, now=None):
    """Shared deterministic quality/SCD computation for local and native Delta writers."""
    if any(not config.get(key) for key in ("source_epoch", "source_system")):
        raise ContractError("Silver requires source_epoch and source_system configuration")
    if (
        settings["event_time_mode"] not in {"simulation", "real"}
        or settings["quarantine_sla_days"] <= 0
    ):
        raise ContractError("Invalid Silver time mode/quarantine SLA")
    corrections = {r["quarantine_id"]: r for r in history}
    active_corrections = {
        k: v
        for k, v in corrections.items()
        if not (
            old.get(k, {}).get("status") == "REJECTED" and old[k].get("correction_id") == v["id"]
        )
    }
    builder = Builder(
        config,
        settings,
        {k: json.loads(v["payload"]) for k, v in active_corrections.items()},
        {k for k, v in old.items() if v["status"] == "REJECTED"},
        now,
    )
    builder.ingest(bronze)
    result = builder.finish()
    verify_model(result)
    quarantine = quarantine_rows(builder, old, corrections, settings)
    result["quarantine_records"] = quarantine
    result["quarantine_corrections"] = [
        {
            "correction_id": r["id"],
            "quarantine_id": r["quarantine_id"],
            "corrected_payload": r["payload"],
            "reason": r["reason"],
            "created_at": r["created_at"],
        }
        for r in history
    ]
    metrics = dict(builder.counts)
    metrics.update(
        {"quarantine_" + k.lower(): v for k, v in Counter(r["status"] for r in quarantine).items()}
    )
    metrics.update({"rows_" + k: len(v) for k, v in result.items()})
    freshness = []
    for source, seconds in settings["freshness_warning_seconds"].items():
        observed = [
            instant(r["_ingested_at"])
            for data in bronze.values()
            for r in data
            if r["_source_type"] == source and not r.get("_reference_manifest")
        ]
        age = (builder.now - max(observed)).total_seconds() if observed else None
        freshness.append(
            {
                "source": source,
                "status": "MISSING" if age is None else "STALE" if age > seconds else "CURRENT",
                "age_seconds": age,
                "warning_threshold_seconds": seconds,
            }
        )
    result["dq_metrics"] = [
        {"metric": k, "metric_value": v, "details": None} for k, v in sorted(metrics.items())
    ]
    result["dq_metrics"].append(
        {
            "metric": "source_freshness",
            "metric_value": sum(r["status"] != "CURRENT" for r in freshness),
            "details": canonical(freshness),
        }
    )
    return result, {
        "created_at": iso(builder.now),
        "quality": metrics,
        "freshness": freshness,
        "quarantine_by_rule": dict(
            Counter(r["failed_rule"] for r in quarantine if r["status"] == "PENDING")
        ),
    }


def build_silver(root, config, settings, now=None, before_publish=None):
    from deltalake import write_deltalake

    root = Path(root).resolve()
    dataset_scope(root, config)
    if (
        settings["event_time_mode"] not in {"simulation", "real"}
        or settings["quarantine_sla_days"] <= 0
    ):
        raise ContractError("Invalid Silver time mode/quarantine SLA")
    with writer_lock(root, "silver.lock"):
        ledger = Quarantine(root)
        recover_quarantine(root, ledger)
        old = ledger.rows()
        bronze, versions = read_bronze(root)
        references, reference_versions = read_reference_files(root, config["source_epoch"])
        for table, rows in references.items():
            bronze.setdefault(table, []).extend(
                rows
            )  # Ephemeral adapter labels, never Delta tables.
        result, evaluation = evaluate_silver_inputs(
            bronze, config, settings, old, ledger.correction_history(), now
        )
        quarantine = result["quarantine_records"]
        generation = "g-" + uuid.uuid4().hex
        destination = root / "silver/generations" / generation
        destination.mkdir(parents=True)
        row_counts, hashes = {}, {}
        for table in SCHEMAS:
            values = result.get(table, [])
            values.sort(key=canonical)
            data, published_rows = arrow_table(table, values, include_rows=True)
            write_deltalake(str(destination / table), data, mode="error")
            row_counts[table] = len(values)
            hashes[table] = digest(published_rows)
        report = {
            "generation": generation,
            "source_epoch": config["source_epoch"],
            "created_at": evaluation["created_at"],
            "input_bronze_versions": versions,
            "table_rows": row_counts,
            "table_business_hashes": hashes,
            **evaluation,
            "execution": "LOCAL_FULL_REBUILD_FROM_PINNED_DELTA_SNAPSHOTS",
            "azure_deployed": False,
        }
        save_state(destination / "quarantine-control.json", quarantine)
        report["reference_files"] = reference_versions
        save_state(destination / "manifest.json", report)
        if before_publish:
            before_publish(destination)  # Recovery fault-injection hook used by tests.
        save_state(
            root / "state/silver-current.json",
            {"generation": generation, "source_epoch": config["source_epoch"]},
        )
        ledger.sync(generation, quarantine)
        save_state(root / "state/silver-report.json", report)
        return report


def quality(root):
    path = published_path(root)
    if path is None:
        raise ContractError("Build Silver first: run.ps1 silver")
    report = read_json(path / "manifest.json")
    return {
        "generation": report["generation"],
        "table_rows": report["table_rows"],
        "quarantine_by_rule": report["quarantine_by_rule"],
        "quality": report["quality"],
        "freshness": report["freshness"],
    }
