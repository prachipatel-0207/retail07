"""Databricks wheel entry point: Auto Loader files and Event Hubs/Kafka to raw Delta."""

import argparse
import json
import re
from datetime import datetime, timezone

from retail.bronze import COLUMNS, FILE_TABLES, REFERENCE_FILES
from retail.bronze_columns import (
    SPECS,
    VERSION,
    columns_for,
    raw_fingerprint,
    spark_project,
    sql_expression,
)
from retail.validation import ContractError


def validate_identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ContractError("Catalog must be a lowercase SQL identifier")
    return value


def setup_tables(spark, catalog, source=None):
    validate_identifier(catalog)
    spark.sql(f"ALTER CATALOG {catalog} DISABLE PREDICTIVE OPTIMIZATION")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
    types = {
        "_ingested_at": "TIMESTAMP",
        "_line_number": "BIGINT",
        "_partition": "INT",
        "_offset": "BIGINT",
    }
    cols = ",".join(f"`{c}` {types.get(c, 'STRING')}" for c in COLUMNS)
    for table in sorted(set(FILE_TABLES.values()) | {"inventory_movement_cdc"}):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.bronze.{table} ({cols}) USING DELTA")
        owned = {
            "api": {"api_product_responses", "api_customer_membership"},
            "batch": {
                "store_sale_lines",
                "source_control_totals",
                "loyalty_ledger",
                "physical_counts",
                "return_lines",
            },
            "cdc": {"inventory_balance_cdc", "inventory_movement_cdc"},
            "stream": {"online_sale_events"},
        }
        if source and table in owned[source]:
            ensure_columns(spark, catalog, table)
    if source == "api":
        membership_rows_view(spark, catalog)


def ensure_columns(spark, catalog, table):
    existing = set(spark.table(f"{catalog}.bronze.{table}").columns)
    missing = [c for c in columns_for(table) if c not in existing]
    if missing:
        spark.sql(
            f"ALTER TABLE {catalog}.bronze.{table} ADD COLUMNS ("
            + ",".join(f"`{c}` STRING" for c in missing)
            + ")"
        )


def membership_rows_view(spark, catalog):
    member_fields = "customer_id full_name email registered_at is_active updated_at membership_id enrolled_at tier tier_effective_at points_balance".split()
    # The parent page table and its ingestion IDs stay unchanged; this is a view.
    members = "array<struct<" + ",".join(c + ":string" for c in member_fields) + ">>"
    selects = ",".join(f"r.`{c}` AS `{c}`" for c in member_fields)
    spark.sql(
        f"CREATE OR REPLACE VIEW {catalog}.bronze.api_customer_membership_rows AS SELECT p.*,pos AS _child_index,sha2(concat(p._ingest_id,':',cast(pos as string)),256) AS _row_ingest_id,{selects} FROM {catalog}.bronze.api_customer_membership p LATERAL VIEW posexplode(from_json(p.customer_records,'{members}')) children AS pos,r"
    )


def migrate_columns(spark, args):
    from pyspark.dbutils import DBUtils

    report = {"source_epoch": args.source_epoch, "projection_version": VERSION, "tables": {}}
    for table in SPECS:
        name = f"{args.catalog}.bronze.{table}"
        before = raw_fingerprint(spark.table(name))
        ensure_columns(spark, args.catalog, table)
        assignments = [f"`{c}`={sql_expression(paths)}" for c, paths in SPECS[table].items()]
        assignments.append(f"_projection_version='{VERSION}'")
        spark.sql(
            f"UPDATE {name} SET "
            + ",".join(assignments)
            + f" WHERE _projection_version IS NULL OR _projection_version <> '{VERSION}'"
        )
        after = raw_fingerprint(spark.table(name))
        if before != after:
            raise ContractError(f"Raw data/metadata changed during migration: {table}")
        report["tables"][table] = {
            "before": before,
            "after": after,
            "columns": spark.table(name).columns,
        }
    membership_rows_view(spark, args.catalog)
    path = args.checkpoint_root.rstrip("/") + f"/{args.catalog}/reports/bronze-columns.json"
    DBUtils(spark).fs.put(path, json.dumps(report, indent=2), overwrite=True)
    print(json.dumps(report))
    return report


def files_job(spark, args):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as f

    root = f"{args.landing_root.rstrip('/')}/{args.source_type}/ready"
    frame = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.ndjson")
        .option("cloudFiles.maxFilesPerTrigger", 100)
        .option(
            "cloudFiles.schemaLocation",
            f"{args.checkpoint_root.rstrip('/')}/{args.catalog}/schema_{args.source_type}",
        )
        .load(root)
    )
    entity_name = f.regexp_extract("path", r"/([^/]+)\.ndjson$", 1)
    frame = frame.filter(~entity_name.isin(list(REFERENCE_FILES)))

    def apply(batch, batch_id):
        lines = batch.select(
            "path",
            f.sha2("content", 256).alias("file_hash"),
            f.posexplode(f.split(f.decode("content", "UTF-8"), "\n")).alias("pos", "raw"),
        )
        lines = lines.filter(f.length(f.trim("raw")) > 0)
        entity = f.regexp_extract("path", r"/([^/]+)\.ndjson$", 1)
        capture = f.get_json_object("raw", "$.capture_instance")
        target = f.create_map(*[f.lit(x) for pair in FILE_TABLES.items() for x in pair])[entity]
        target = f.when(
            (entity == "inventory_cdc_changes") & (capture == "dbo_inventory_movement"),
            f.lit("inventory_movement_cdc"),
        ).otherwise(target)
        prepared = lines.select(
            f.sha2(f.concat_ws("|", "path", "file_hash", f.col("pos").cast("string")), 256).alias(
                "_ingest_id"
            ),
            f.col("raw").alias("raw_payload"),
            f.current_timestamp().alias("_ingested_at"),
            f.lit(args.source_type).alias("_source_type"),
            f.coalesce(f.get_json_object("raw", "$.source_system"), f.lit("RETAIL_SQL")).alias(
                "_source_system"
            ),
            f.lit(args.source_epoch).alias("_source_epoch"),
            f.regexp_extract("path", r"/ready/([^/]+)/", 1).alias("_batch_id"),
            entity.alias("_entity"),
            f.col("path").alias("_file_path"),
            f.col("file_hash").alias("_file_sha256"),
            (f.col("pos") + 1).cast("long").alias("_line_number"),
            f.lit(None).cast("string").alias("_topic"),
            f.lit(None).cast("int").alias("_partition"),
            f.lit(None).cast("long").alias("_offset"),
            f.when(f.get_json_object("raw", "$").isNull(), f.lit("UNPARSED_JSON")).alias(
                "_parse_error"
            ),
            target.alias("_target"),
        )
        if prepared.filter(f.col("_target").isNull()).limit(1).count():
            raise ContractError(
                "Unknown source filename; register its Bronze route before continuing"
            )
        for table in sorted(set(FILE_TABLES.values()) | {"inventory_movement_cdc"}):
            part = spark_project(prepared.filter(f.col("_target") == table).select(*COLUMNS), table)
            if not part.isEmpty():
                (
                    DeltaTable.forName(batch.sparkSession, f"{args.catalog}.bronze.{table}")
                    .alias("t")
                    .merge(part.alias("s"), "t._ingest_id=s._ingest_id")
                    .whenNotMatchedInsertAll()
                    .execute()
                )

    query = (
        frame.writeStream.foreachBatch(apply)
        .option(
            "checkpointLocation",
            f"{args.checkpoint_root.rstrip('/')}/{args.catalog}/bronze_{args.source_type}",
        )
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def stream_job(spark, args):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as f

    options = kafka_options(args)
    source = (
        spark.readStream.format("kafka")
        .options(**options)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", 10000)
        .load()
    )
    decoded = f.decode("value", "UTF-8")
    invalid = f.encode(decoded, "UTF-8") != f.col("value")
    raw = f.when(invalid, f.concat(f.lit("base64:"), f.base64("value"))).otherwise(decoded)
    frame = source.select(
        f.sha2(
            f.concat_ws(
                "|",
                f.lit(args.source_epoch),
                "topic",
                f.col("partition").cast("string"),
                f.col("offset").cast("string"),
            ),
            256,
        ).alias("_ingest_id"),
        raw.alias("raw_payload"),
        f.current_timestamp().alias("_ingested_at"),
        f.lit("stream").alias("_source_type"),
        f.lit("RETAIL_SQL").alias("_source_system"),
        f.lit(args.source_epoch).alias("_source_epoch"),
        f.lit("pos-kafka").alias("_batch_id"),
        f.lit("online_sale_events").alias("_entity"),
        f.lit(None).cast("string").alias("_file_path"),
        f.lit(None).cast("string").alias("_file_sha256"),
        f.lit(None).cast("long").alias("_line_number"),
        f.col("topic").alias("_topic"),
        f.col("partition").alias("_partition"),
        f.col("offset").alias("_offset"),
        f.when(invalid, f.lit("INVALID_UTF8_BASE64_RETAINED"))
        .when(f.get_json_object(decoded, "$").isNull(), f.lit("UNPARSED_JSON"))
        .alias("_parse_error"),
    )

    def apply(batch, batch_id):
        (
            DeltaTable.forName(batch.sparkSession, f"{args.catalog}.bronze.online_sale_events")
            .alias("t")
            .merge(
                spark_project(batch.dropDuplicates(["_ingest_id"]), "online_sale_events").alias(
                    "s"
                ),
                "t._ingest_id=s._ingest_id",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    query = (
        frame.writeStream.foreachBatch(apply)
        .option(
            "checkpointLocation", f"{args.checkpoint_root.rstrip('/')}/{args.catalog}/bronze_stream"
        )
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def kafka_options(args):
    """Use UC-managed OAuth, never a connection string or embedded token."""
    if not args.kafka_bootstrap or not args.kafka_topic or not args.service_credential:
        raise ContractError("Kafka bootstrap/topic and a UC service credential are required")
    return {
        "kafka.bootstrap.servers": args.kafka_bootstrap,
        "subscribe": args.kafka_topic,
        "databricks.serviceCredential": args.service_credential,
    }


def audit(spark, args):
    from pyspark.dbutils import DBUtils
    from pyspark.sql import functions as f

    counts = {}
    sources = {}
    cdc_ops = set()
    for table in sorted(set(FILE_TABLES.values()) | {"inventory_movement_cdc"}):
        name = f"{args.catalog}.bronze.{table}"
        frame = spark.table(name)
        counts[table] = frame.count()
        if frame.groupBy("_ingest_id").count().filter("count > 1").limit(1).count():
            raise ContractError(f"Duplicate raw ingest identity in {name}")
        for row in frame.groupBy("_source_type").count().collect():
            sources[row["_source_type"]] = sources.get(row["_source_type"], 0) + row["count"]
        if table in {"inventory_balance_cdc", "inventory_movement_cdc"}:
            rows = spark.sql(
                f"SELECT DISTINCT get_json_object(raw_payload, '$.raw_payload.__$operation') op "
                f"FROM {name} WHERE get_json_object(raw_payload, '$.record_kind')='CHANGE'"
            ).collect()
            cdc_ops.update(int(row.op) for row in rows if row.op is not None)
    report = {
        "catalog": args.catalog,
        "source_epoch": args.source_epoch,
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "table_row_counts": counts,
        "source_row_counts": sources,
        "native_cdc_operations": sorted(cdc_ops),
        "duplicate_ingest_ids": 0,
        "mode": args.mode,
        "source_type": args.source_type,
    }
    online = spark.table(f"{args.catalog}.bronze.online_sale_events")
    report["online_parse_errors"] = online.filter("_parse_error IS NOT NULL").count()
    report["sample_online_event_ids"] = [
        row.event_id
        for row in online.select(f.get_json_object("raw_payload", "$.event_id").alias("event_id"))
        .where("event_id IS NOT NULL")
        .distinct()
        .orderBy("event_id")
        .limit(100)
        .collect()
    ]
    path = f"{args.checkpoint_root.rstrip('/')}/{args.catalog}/reports/{args.mode}-{args.source_type}.json"
    DBUtils(spark).fs.put(path, json.dumps(report, indent=2), overwrite=True)
    print(json.dumps(report, indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--operation", choices=["ingest", "migrate-columns"], default="ingest")
    parser.add_argument("--mode", choices=["files", "stream", "migrate-references"], required=True)
    parser.add_argument("--source-type", choices=["api", "batch", "cdc"], default="batch")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--landing-root", default="")
    parser.add_argument("--reference-root", default="")
    parser.add_argument("--checkpoint-root", required=True)
    parser.add_argument("--source-epoch", required=True)
    parser.add_argument("--kafka-bootstrap", default="")
    parser.add_argument("--kafka-topic", default="")
    parser.add_argument("--secret-scope", default="")
    parser.add_argument("--secret-key", default="eventhub-connection-string")
    parser.add_argument("--service-credential", default="")
    args = parser.parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    setup_tables(spark, args.catalog, "stream" if args.mode == "stream" else args.source_type)
    if args.operation == "migrate-columns":
        migrate_columns(spark, args)
        return 0
    if args.mode == "migrate-references":
        from retail.databricks_reference_migration import migrate

        migrate(spark, args)
        audit(spark, args)
        return 0
    (files_job if args.mode == "files" else stream_job)(spark, args)
    if args.mode == "stream" or args.source_type == "cdc":
        audit(spark, args)
    return 0
