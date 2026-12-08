"""Retire backed-up reference tables; preserve transactional Bronze data."""

import hashlib
import json
from collections import Counter

from retail.bronze import FILE_TABLES, REFERENCE_TABLES
from retail.databricks_silver import read_reference_inputs, read_silver_inputs
from retail.silver import Builder
from retail.validation import ContractError


def payloads(rows):
    return Counter(
        (r["_entity"], hashlib.sha256(r["raw_payload"].encode()).hexdigest()) for r in rows
    )


def migrate(spark, args):
    from pyspark.dbutils import DBUtils

    root = args.reference_root or args.landing_root.rstrip("/") + "/reference"
    references, versions = read_reference_inputs(spark, root, args.source_epoch, include_seed=True)
    names = set(FILE_TABLES.values()) | {"inventory_movement_cdc"}
    before = {name: spark.table(f"{args.catalog}.bronze.{name}").count() for name in sorted(names)}
    backed_up = {}
    for name in sorted(REFERENCE_TABLES):
        table = f"{args.catalog}.bronze.{name}"
        if not spark.catalog.tableExists(table):
            continue
        original = [
            r.asDict() for r in spark.table(table).select("_entity", "raw_payload").collect()
        ]
        missing = payloads(original) - payloads(references.get(name, []))
        if missing:
            raise ContractError(
                f"ADLS files do not cover {len(missing)} source values in {table}; nothing dropped"
            )
        backed_up[name] = len(original)
    inputs, input_versions = read_silver_inputs(spark, args.catalog, root, args.source_epoch)
    builder = Builder(
        {"source_epoch": args.source_epoch, "source_system": "RETAIL_SQL"},
        {"event_time_mode": "simulation", "future_tolerance_seconds": 300},
    )
    builder.ingest(inputs)
    builder.dimensions()
    dimensions = {k: len(v) for k, v in builder.out.items() if k.startswith("dim_")}
    if not dimensions.get("dim_product") or not dimensions.get("dim_store"):
        raise ContractError("Silver dimensions cannot be built from files; nothing dropped")
    preflight = {
        "reference_files": versions,
        "reference_tables_backed_up": backed_up,
        "transactional_rows_before": before,
        "silver_dimension_preview": dimensions,
        "silver_inputs": input_versions,
        "drop_preflight_passed": True,
    }
    dbutils = DBUtils(spark)
    destination = args.checkpoint_root.rstrip("/") + f"/{args.catalog}/reports/reference-migration"
    dbutils.fs.put(destination + "-preflight.json", json.dumps(preflight, indent=2), overwrite=True)
    for name in sorted(backed_up):
        spark.sql(f"DROP TABLE IF EXISTS {args.catalog}.bronze.{name}")
    after = {name: spark.table(f"{args.catalog}.bronze.{name}").count() for name in sorted(names)}
    if before != after:
        raise ContractError("Transactional Bronze counts changed during migration")
    report = {
        **preflight,
        "tables_dropped": sorted(backed_up),
        "transactional_rows_after": after,
        "transactional_rows_unchanged": True,
        "master_tables_remaining": [
            name
            for name in sorted(REFERENCE_TABLES)
            if spark.catalog.tableExists(f"{args.catalog}.bronze.{name}")
        ],
    }
    if report["master_tables_remaining"]:
        raise ContractError("Some reference tables still exist")
    dbutils.fs.put(destination + ".json", json.dumps(report, indent=2), overwrite=True)
    print(json.dumps(report, indent=2))
    return report
