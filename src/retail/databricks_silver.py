"""Silver input adapter: transactional Bronze plus verified raw ADLS reference files.

The bounded lab reader returns Python envelopes for the existing quality/SCD model.
Reference labels in that model are virtual inputs, not physical Bronze tables.
"""

import hashlib
import json
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from retail.bronze import FILE_TABLES
from retail.bronze_columns import columns_for
from retail.reference_files import reference_records
from retail.validation import ContractError


def read_reference_inputs(spark, reference_root, epoch, include_seed=False):
    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)
    groups, versions, seen = {}, {}, {}
    directory = reference_root.rstrip("/") + "/ready"
    for entry in sorted(dbutils.fs.ls(directory), key=lambda x: x.path):
        identity = entry.name.rstrip("/")
        if not re.fullmatch(r"[a-f0-9]{64}", identity):
            continue
        manifest_path = entry.path.rstrip("/") + "/manifest.json"
        text = dbutils.fs.head(manifest_path, 1024 * 1024)
        if hashlib.sha256(text.encode()).hexdigest() != identity:
            raise ContractError("Reference manifest digest mismatch")
        manifest = json.loads(text)
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            (folder / "manifest.json").write_text(text, encoding="utf-8", newline="")
            for item in manifest["files"]:
                name = item["path"]
                if not re.fullmatch(r"[a-z][a-z0-9_]*\.ndjson", name):
                    raise ContractError("Unsafe reference filename")
            paths = [entry.path.rstrip("/") + "/" + item["path"] for item in manifest["files"]]
            for row in (
                spark.read.format("binaryFile").load(paths).select("path", "content").collect()
            ):
                (folder / row.path.rsplit("/", 1)[-1]).write_bytes(bytes(row.content))
            values = reference_records(folder, epoch, include_seed=include_seed)
            for label, records in values.items():
                for row in records:
                    key = row["_ingest_id"]
                    if key in seen:
                        if seen[key] != row["raw_payload"]:
                            raise ContractError("Conflicting immutable reference identity")
                        continue
                    seen[key] = row["raw_payload"]
                    row["_file_path"] = entry.path.rstrip("/") + "/" + row["_entity"] + ".ndjson"
                    groups.setdefault(label, []).append(row)
        versions[manifest_path] = identity
    if not versions:
        raise ContractError("No committed reference files: refusing a reference-free Silver build")
    return groups, versions


def observation_payload(raw):
    """Small inspectable summaries, including malformed records, without API bodies."""
    try:
        body = json.loads(raw)
    except (ValueError, TypeError):
        return {"unparsed_json": str(raw)[:300]}
    if not isinstance(body, dict):
        return {"json_type": type(body).__name__}
    keys = {
        "sale_id",
        "line_no",
        "product_id",
        "location_id",
        "event_id",
        "channel",
        "business_date",
        "quantity",
        "record_kind",
        "capture_instance",
        "http_status",
        "captured_at",
        "source_epoch",
        "__$operation",
        "on_hand_qty",
        "reserved_qty",
        "last_movement_seq",
    }
    result = {k: v for k, v in body.items() if k in keys}
    if isinstance(body.get("raw_payload"), dict):
        result["raw_payload"] = {k: v for k, v in body["raw_payload"].items() if k in keys}
    return result


def sale_evidence(inputs, sales):
    """Exact cohort counts; recent-row previews are intentionally incomplete."""
    from collections import Counter

    result = {}
    for table in ("store_sale_lines", "online_sale_events", "inventory_movement_cdc"):
        counts = Counter()
        for row in inputs[table]:
            try:
                body = json.loads(row["raw_payload"])
            except (ValueError, TypeError):
                continue
            if not isinstance(body, dict):
                continue
            payload = body.get("raw_payload", {}) if table.endswith("_cdc") else body
            if isinstance(payload, dict) and payload.get("sale_id"):
                counts[payload["sale_id"]] += 1
        result[table] = dict(counts)
    result["fact_sales"] = dict(Counter(row["sale_id"] for row in sales))
    return result


def read_bronze_inputs(spark, catalog):
    from delta.tables import DeltaTable

    groups, versions = {}, {}
    for table in sorted(set(FILE_TABLES.values()) | {"inventory_movement_cdc"}):
        name = f"{catalog}.bronze.{table}"
        version = DeltaTable.forName(spark, name).history(1).select("version").first().version
        versions[table] = version
        rows = (
            spark.read.option("versionAsOf", version)
            .table(name)
            .select(*columns_for(table))
            .limit(250001)
            .collect()
        )
        if len(rows) + sum(map(len, groups.values())) > 250000:
            raise ContractError("Trial Bronze input limit exceeded before model evaluation")
        groups[table] = []
        for value in rows:
            row = value.asDict()
            stamp = row["_ingested_at"]
            if isinstance(stamp, datetime):
                row["_ingested_at"] = stamp.replace(tzinfo=timezone.utc).isoformat()
            groups[table].append(row)
    return groups, versions


def read_silver_inputs(spark, catalog, reference_root, epoch):
    bronze, versions = read_bronze_inputs(spark, catalog)
    references, files = read_reference_inputs(spark, reference_root, epoch)
    return {**bronze, **references}, {"bronze_versions": versions, "reference_files": files}


SPARK_TYPES = {
    "str": "STRING",
    "long": "BIGINT",
    "int": "INT",
    "bool": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "date": "DATE",
    "money": "DECIMAL(18,2)",
    "cost": "DECIMAL(18,4)",
}


def spark_schema(name):
    from retail.silver_schema import SCHEMAS

    return ", ".join(
        f"`{key}` {SPARK_TYPES[kind]}"
        for key, kind in (piece.split(":") for piece in SCHEMAS[name].split())
    )


def storage_plan(publication, hashes, counts, previous_rows):
    """Reuse immutable table data only when both its content hash and count match."""
    old = {r["table_name"]: r for r in previous_rows}
    return [
        {
            "publication_id": publication,
            "table_name": name,
            "storage_publication_id": old[name]["storage_publication_id"]
            if name in old
            and old[name]["business_hash"] == value
            and old[name]["row_count"] == counts[name]
            else publication,
            "business_hash": value,
            "row_count": counts[name],
        }
        for name, value in sorted(hashes.items())
    ]


def publish(spark, args):
    """Bounded trial build; stage typed Delta partitions then switch one pointer."""
    import uuid
    from collections import Counter

    from delta.tables import DeltaTable
    from pyspark.dbutils import DBUtils
    from pyspark.sql.functions import col

    from retail.silver import canonical, digest, iso
    from retail.silver_schema import SCHEMAS, arrow_table
    from retail.silver_store import evaluate_silver_inputs, validate_correction

    if not re.fullmatch(r"[a-z][a-z0-9_]*", args.catalog):
        raise ContractError("Unsafe catalog identifier")
    catalog, epoch = args.catalog, args.source_epoch
    for schema in ("silver", "silver_storage", "silver_control"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    control = f"{catalog}.silver_control"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {control}.current "
        "(slot STRING, source_epoch STRING, publication_id STRING, published_at TIMESTAMP) USING DELTA"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {control}.publication_runs "
        "(publication_id STRING, source_epoch STRING, status STRING, recorded_at TIMESTAMP, details STRING) USING DELTA"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {control}.correction_log "
        "(id STRING, quarantine_id STRING, payload STRING, reason STRING, created_at STRING, source_epoch STRING) USING DELTA"
    )
    pointers = spark.table(f"{control}.current").collect()
    if len(pointers) > 1 or any(r.slot != "current" or r.source_epoch != epoch for r in pointers):
        raise ContractError("Invalid publication pointer or foreign source epoch")
    previous = pointers[0].publication_id if pointers else None
    mapping_name = f"{control}.publication_tables"
    mapping_schema = "publication_id STRING, table_name STRING, storage_publication_id STRING, business_hash STRING, row_count BIGINT"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {mapping_name} ({mapping_schema}) USING DELTA")
    previous_map = (
        [
            r.asDict()
            for r in spark.table(mapping_name).where(col("publication_id") == previous).collect()
        ]
        if previous
        else []
    )
    if previous and not previous_map:
        # Adopt the legacy current publication before changing any view. This
        # preserves the visible dataset throughout an interrupted migration.
        row = (
            spark.table(f"{control}.publication_runs")
            .where((col("publication_id") == previous) & (col("status") == "PUBLISHED"))
            .select("details")
            .first()
        )
        if row is None:
            raise ContractError("Cannot adopt a publication without its validated audit")
        legacy = json.loads(row.details)
        previous_map = storage_plan(
            previous, legacy["table_business_hashes"], legacy["table_rows"], []
        )
        spark.createDataFrame(previous_map, schema=mapping_schema).write.mode("append").saveAsTable(
            mapping_name
        )
    if previous_map and (
        len(previous_map) != len(SCHEMAS) or {r["table_name"] for r in previous_map} != set(SCHEMAS)
    ):
        raise ContractError("Incomplete previous publication mapping")
    old = {}
    if previous:
        old = {
            r.quarantine_id: r.asDict()
            for r in spark.table(f"{catalog}.silver_storage.quarantine_records")
            .where(
                col("_publication_id")
                == next(
                    r["storage_publication_id"]
                    for r in previous_map
                    if r["table_name"] == "quarantine_records"
                )
            )
            .drop("_publication_id")
            .collect()
        }
        for row in old.values():
            for key in ("first_seen", "last_attempt", "resolved_at"):
                if row[key] is not None:
                    row[key] = iso(row[key])
    dbutils = DBUtils(spark)
    if args.operation == "correct":
        prefix = args.checkpoint_root.rstrip("/") + f"/{catalog}/silver_requests/corrections/"
        if not args.correction_uri.startswith(prefix) or not re.fullmatch(
            r"[a-f0-9]{32}\.json", args.correction_uri[len(prefix) :]
        ):
            raise ContractError("Correction request must be an immutable project request file")
        request = json.loads(dbutils.fs.head(args.correction_uri, 1024 * 1024))
        if request["source_epoch"] != epoch:
            raise ContractError("Correction source epoch mismatch")
        validate_correction(
            old.get(request["quarantine_id"]), request["payload"], request["reason"]
        )
        incoming = spark.createDataFrame(
            [
                (
                    request["id"],
                    request["quarantine_id"],
                    canonical(request["payload"]),
                    request["reason"],
                    request["created_at"],
                    epoch,
                )
            ],
            "id STRING, quarantine_id STRING, payload STRING, reason STRING, created_at STRING, source_epoch STRING",
        )
        DeltaTable.forName(spark, f"{control}.correction_log").alias("t").merge(
            incoming.alias("s"), "t.id = s.id"
        ).whenNotMatchedInsertAll().execute()
    history = [
        r.asDict()
        for r in spark.table(f"{control}.correction_log")
        .where(col("source_epoch") == epoch)
        .orderBy("created_at", "id")
        .collect()
    ]
    publication = "p" + uuid.uuid4().hex

    def audit(status, details):
        spark.createDataFrame(
            [
                (
                    publication,
                    epoch,
                    status,
                    datetime.now(timezone.utc),
                    canonical(details),
                )
            ],
            "publication_id STRING, source_epoch STRING, status STRING, recorded_at TIMESTAMP, details STRING",
        ).write.mode("append").saveAsTable(f"{control}.publication_runs")

    audit("STARTED", {"operation": args.operation, "previous": previous})
    try:
        inputs, versions = read_silver_inputs(spark, catalog, args.reference_root, epoch)
        if sum(map(len, inputs.values())) > 250000:
            raise ContractError(
                "Trial bounded reader limit exceeded; use a distributed implementation"
            )
        result, evaluation = evaluate_silver_inputs(
            inputs,
            {"source_epoch": epoch, "source_system": args.source_system},
            json.loads(args.settings_json),
            old,
            history,
        )
        counts, hashes, normalized = {}, {}, {}
        for name in SCHEMAS:
            values = sorted(result.get(name, []), key=canonical)
            _, rows = arrow_table(name, values, include_rows=True)
            normalized[name] = rows
            counts[name], hashes[name] = len(rows), digest(rows)
        membership_view_check = None
        if args.operation == "verify-columns":
            previous_hashes = {r["table_name"]: r["business_hash"] for r in previous_map}
            changed = [
                name
                for name, value in hashes.items()
                if name not in {"quarantine_records", "dq_metrics"}
                and previous_hashes.get(name) != value
            ]
            if changed:
                raise ContractError(
                    "Schema-only validation changed business results; refusing publication: "
                    + ",".join(changed)
                )
        if args.operation == "verify-columns":
            from retail.bronze_columns import text_value

            fields = ("customer_id", "membership_id", "tier", "points_balance")
            expected = []
            for page in inputs["api_customer_membership"]:
                try:
                    body = json.loads(json.loads(page["raw_payload"])["body_text"])
                    data = body.get("data", [])
                    if not isinstance(data, list):
                        continue
                    for pos, member in enumerate(data):
                        if isinstance(member, dict):
                            expected.append(
                                (
                                    page["_ingest_id"],
                                    pos,
                                    *[text_value(member.get(k)) for k in fields],
                                )
                            )
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
            actual = [
                tuple(row)
                for row in spark.table(f"{catalog}.bronze.api_customer_membership_rows")
                .select("_ingest_id", "_child_index", *fields)
                .collect()
            ]
            if Counter(actual) != Counter(expected):
                raise ContractError(
                    "API membership rows view differs from retained HTTP page records"
                )
            membership_view_check = {
                "expected_rows": len(expected),
                "actual_rows": len(actual),
                "all_member_keys_and_values_match": True,
            }
        plan = storage_plan(publication, hashes, counts, previous_map)
        written, reused = [], []
        for item in plan:
            name, storage_id = item["table_name"], item["storage_publication_id"]
            storage = f"{catalog}.silver_storage.{name}"
            ddl = "_publication_id STRING, " + spark_schema(name)
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {storage} ({ddl}) USING DELTA PARTITIONED BY (_publication_id)"
            )
            if storage_id == publication:
                data = [dict(_publication_id=publication, **row) for row in normalized[name]]
                spark.createDataFrame(data, schema=ddl).write.mode("append").saveAsTable(storage)
                written.append(name)
            else:
                reused.append(name)
            if (
                spark.table(storage).where(col("_publication_id") == storage_id).count()
                != counts[name]
            ):
                raise ContractError(f"Persisted/reused count mismatch: {name}")
            columns = ", ".join(
                "d.`" + piece.split(":")[0] + "`" for piece in SCHEMAS[name].split()
            )
            if (
                spark.catalog.tableExists(f"{catalog}.silver.{name}")
                and spark.catalog.getTable(f"{catalog}.silver.{name}").tableType != "VIEW"
            ):
                raise ContractError("Refusing to replace a physical Silver object with a view")
            spark.sql(
                f"CREATE OR REPLACE VIEW {catalog}.silver.{name} AS SELECT {columns} FROM {storage} d "
                f"JOIN {mapping_name} m ON d._publication_id = m.storage_publication_id AND m.table_name = '{name}' "
                f"JOIN {control}.current p ON m.publication_id = p.publication_id AND p.slot = 'current'"
            )
        spark.createDataFrame(plan, schema=mapping_schema).write.mode("append").saveAsTable(
            mapping_name
        )
        report = {
            "publication_id": publication,
            "previous_publication_id": previous,
            "source_epoch": epoch,
            "operation": args.operation,
            "table_rows": counts,
            "tables_written": sorted(written),
            "tables_reused": sorted(reused),
            "storage_publications": {r["table_name"]: r["storage_publication_id"] for r in plan},
            "table_business_hashes": hashes,
            "inputs": versions,
            "api_membership_view_validation": membership_view_check,
            "bronze_column_samples": {
                table: [
                    {
                        c: r.get(c)
                        for c in (
                            "_ingest_id",
                            "_projection_version",
                            "sale_id",
                            "line_no",
                            "product_id",
                            "product_name",
                            "customer_id",
                            "quantity",
                            "total_amount",
                            "location_id",
                            "on_hand_qty",
                            "operation",
                            "start_lsn",
                            "http_status",
                            "barcode",
                            "page",
                        )
                        if c in r
                    }
                    for r in sorted(
                        inputs[table],
                        key=lambda r: (r["_ingested_at"], r["_ingest_id"]),
                        reverse=True,
                    )[:5]
                ]
                for table in versions["bronze_versions"]
            },
            "bronze_row_counts": {t: len(inputs[t]) for t in versions["bronze_versions"]},
            "sale_evidence": sale_evidence(inputs, normalized["fact_sales"]),
            "bronze_recent_records": {
                t: [
                    {
                        "ingested_at": r["_ingested_at"],
                        "file_path": r["_file_path"],
                        "topic": r["_topic"],
                        "offset": r["_offset"],
                        "payload": observation_payload(r["raw_payload"]),
                    }
                    for r in sorted(
                        inputs[t], key=lambda r: (r["_ingested_at"], r["_ingest_id"]), reverse=True
                    )[:20]
                ]
                for t in versions["bronze_versions"]
            },
            "recent_sales": sorted(
                normalized["fact_sales"],
                key=lambda r: (str(r["sale_ts"]), r["sale_id"], r["line_no"]),
                reverse=True,
            )[:20],
            "recent_inventory": sorted(
                normalized["inventory_current"],
                key=lambda r: (str(r["source_updated_at"]), r["location_id"], r["product_id"]),
                reverse=True,
            )[:20],
            **evaluation,
            "quarantine_status": dict(Counter(r["status"] for r in result["quarantine_records"])),
            "quarantine_first_seen_hash": digest(
                sorted(
                    (r["quarantine_id"], iso(r["first_seen"])) for r in result["quarantine_records"]
                )
            ),
            "quarantine_attempts": {
                "maximum": max(
                    (r["reprocess_attempts"] for r in result["quarantine_records"]), default=0
                ),
                "records_retried": sum(
                    r["reprocess_attempts"] > 0 for r in result["quarantine_records"]
                ),
                "previous_records_loaded": len(old),
            },
            "execution": "DATABRICKS_BOUNDED_FULL_REBUILD_FROM_PINNED_INPUTS",
        }
        audit("VALIDATED", report)
        # Optimistic comparison avoids switching over a publication that changed
        # during this run. This job also has max_concurrent_runs=1.
        latest = spark.table(f"{control}.current").collect()
        if (latest[0].publication_id if latest else None) != previous:
            raise ContractError("Publication pointer changed concurrently; refusing promotion")
        pointer = spark.createDataFrame(
            [("current", epoch, publication, datetime.now(timezone.utc))],
            "slot STRING, source_epoch STRING, publication_id STRING, published_at TIMESTAMP",
        )
        DeltaTable.forName(spark, f"{control}.current").alias("t").merge(
            pointer.alias("s"), "t.slot = s.slot"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        audit("PUBLISHED", report)
        # Only after the pointer commit: prune obsolete live rows. Delta retains
        # removed files for normal time travel; never disable retention or VACUUM 0.
        cleanup = {}
        try:
            for item in plan:
                name, keep = item["table_name"], item["storage_publication_id"]
                storage = f"{catalog}.silver_storage.{name}"
                stale = spark.table(storage).where(col("_publication_id") != keep).count()
                if stale:
                    DeltaTable.forName(spark, storage).delete(col("_publication_id") != keep)
                if spark.table(storage).count() != counts[name]:
                    raise ContractError(f"Active storage count mismatch after pruning: {name}")
                cleanup[name] = stale
            report["obsolete_live_rows_removed"] = cleanup
            audit("CLEANED", {"obsolete_live_rows_removed": cleanup})
        except Exception as cleanup_error:
            report["cleanup_error"] = str(cleanup_error)[-3000:]
            audit("CLEANUP_FAILED", {"error": report["cleanup_error"]})
        path = args.checkpoint_root.rstrip("/") + f"/{catalog}/reports/silver.json"
        dbutils.fs.put(path, canonical(report), overwrite=True)
        print(canonical(report))
        return report
    except Exception as error:
        audit("FAILED", {"error": str(error)[-4000:]})
        raise


def main(argv=None):
    import argparse

    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--operation",
        choices=["build", "reprocess", "correct", "verify-columns", "gold"],
        default="build",
    )
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--reference-root", required=True)
    parser.add_argument("--checkpoint-root", required=True)
    parser.add_argument("--source-epoch", required=True)
    parser.add_argument("--source-system", default="RETAIL_SQL")
    parser.add_argument("--settings-json", required=True)
    parser.add_argument("--correction-uri", default="")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if args.operation == "gold":
        from retail.databricks_gold import publish as publish_gold

        publish_gold(spark, args)
    else:
        publish(spark, args)
