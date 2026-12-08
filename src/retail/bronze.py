"""Raw Bronze envelopes and local Delta verification (no business-row filtering)."""

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from retail.delivery import verify
from retail.validation import ContractError

REFERENCE_FILES = {
    "products": "product_reference",
    "locations": "location_reference",
    "customers": "customer_reference",
    "memberships": "membership_reference",
    "suppliers": "supplier_reference",
    "promotions": "promotion_reference",
    "promotion_products": "promotion_reference",
    "inventory_policies": "inventory_policy_reference",
    "inventory_balances": "inventory_initial_seed",
}
REFERENCE_TABLES = frozenset(REFERENCE_FILES.values())
FILE_TABLES = {
    "store_sale_lines": "store_sale_lines",
    "source_control_totals": "source_control_totals",
    "return_lines": "return_lines",
    "physical_counts": "physical_counts",
    "loyalty_ledger": "loyalty_ledger",
    "api_product_responses": "api_product_responses",
    "api_customer_membership": "api_customer_membership",
    "online_sale_events": "online_sale_events",
    "inventory_cdc_changes": "inventory_balance_cdc",
}
COLUMNS = [
    "_ingest_id",
    "raw_payload",
    "_ingested_at",
    "_source_type",
    "_source_system",
    "_source_epoch",
    "_batch_id",
    "_entity",
    "_file_path",
    "_file_sha256",
    "_line_number",
    "_topic",
    "_partition",
    "_offset",
    "_parse_error",
]


def table_for(entity, payload=None):
    if entity not in FILE_TABLES:
        raise ContractError(f"Unregistered raw source entity: {entity}")
    if entity == "inventory_cdc_changes" and isinstance(payload, dict):
        if payload.get("capture_instance") == "dbo_inventory_movement":
            return "inventory_movement_cdc"
    return FILE_TABLES[entity]


def raw_envelope(raw, source_type, source_system, source_epoch, batch_id, identity, **provenance):
    try:
        json.loads(raw)
        error = None
    except (ValueError, TypeError):
        error = "MALFORMED_JSON"
    row = dict.fromkeys(COLUMNS)
    row.update(
        _ingest_id=hashlib.sha256(identity.encode()).hexdigest(),
        raw_payload=raw,
        _ingested_at=datetime.now(timezone.utc).isoformat(),
        _source_type=source_type,
        _source_system=source_system,
        _source_epoch=source_epoch,
        _batch_id=batch_id,
        _parse_error=error,
        **provenance,
    )
    # Keep original bytes as text; additive business fields are projected at the table write.
    return row


def delivery_records(folder, source_type, source_epoch):
    if source_type not in {"api", "batch", "cdc"}:
        raise ContractError("File delivery type must be api, batch or cdc")
    folder = Path(folder)
    manifest = verify(folder, parse_json=False)
    digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
    groups = {}
    for item in manifest["files"]:
        entity = Path(item["path"]).stem
        if entity in REFERENCE_FILES:
            continue  # Raw master/seed files are Silver inputs, never Bronze Delta tables.
        table_for(entity)  # Reject routing errors before accepting an unknown feed silently.
        raw_bytes = (folder / item["path"]).read_bytes()
        for number, raw in enumerate(raw_bytes.decode("utf-8").split("\n"), 1):
            if not raw.strip():
                continue
            try:
                body = json.loads(raw)
            except ValueError:
                body = None
            table = table_for(entity, body)
            source = (
                body.get("source_system", "RETAIL_SQL") if isinstance(body, dict) else "RETAIL_SQL"
            )
            groups.setdefault(table, []).append(
                raw_envelope(
                    raw,
                    source_type,
                    source,
                    source_epoch,
                    digest,
                    f"{digest}:{item['path']}:{item['sha256']}:{number}",
                    _entity=entity,
                    _file_path=str((folder / item["path"]).resolve()),
                    _file_sha256=item["sha256"],
                    _line_number=number,
                )
            )
    return groups


def broker_record(body_bytes, topic, partition, offset, source_epoch, query_name="pos"):
    if not isinstance(body_bytes, bytes):
        raise ContractError("Broker input must retain original bytes")
    raw = body_bytes.decode("utf-8", errors="replace")
    row = raw_envelope(
        raw,
        "stream",
        "RETAIL_SQL",
        source_epoch,
        query_name,
        f"{source_epoch}:{topic}:{partition}:{offset}",
        _entity="online_sale_events",
        _topic=topic,
        _partition=partition,
        _offset=offset,
    )
    if raw.encode("utf-8") != body_bytes:
        # Original binary survives reversibly in raw_payload instead of silent replacement.
        row["raw_payload"] = "base64:" + __import__("base64").b64encode(body_bytes).decode()
        row["_parse_error"] = "INVALID_UTF8_BASE64_RETAINED"
    return row


def write_local_delta(root, groups):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    types = {
        "_ingested_at": pa.timestamp("us", tz="UTC"),
        "_line_number": pa.int64(),
        "_partition": pa.int32(),
        "_offset": pa.int64(),
    }
    from retail.bronze_columns import columns_for, local_backfill, project

    results = {}
    for table, rows in groups.items():
        if not re.fullmatch(r"[a-z][a-z0-9_]*", table):
            raise ContractError("Invalid Bronze table identifier")
        if not rows:
            continue
        # Raw duplicate records at different line numbers/offsets survive. Replaying the
        # SAME delivered file or offset is idempotent; business dedup is a Silver concern.
        unique = {r["_ingest_id"]: project(table, r) for r in rows}
        schema = pa.schema(
            [pa.field(name, types.get(name, pa.string())) for name in columns_for(table)]
        )
        values = [
            dict(row, _ingested_at=datetime.fromisoformat(row["_ingested_at"]))
            for row in unique.values()
        ]
        data = pa.Table.from_pylist(values, schema=schema)
        path = Path(root) / table
        if not (path / "_delta_log").exists():
            write_deltalake(str(path), data, mode="error")
            results[table] = len(unique)
        else:
            local_backfill(path, table)
            metrics = (
                DeltaTable(str(path))
                .merge(
                    data,
                    predicate="target._ingest_id=source._ingest_id",
                    source_alias="source",
                    target_alias="target",
                )
                .when_not_matched_insert_all()
                .execute()
            )
            results[table] = metrics["num_target_rows_inserted"]
    return results
