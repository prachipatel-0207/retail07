"""Lossless raw-text Bronze projections shared by Spark, local Delta and Silver."""

import hashlib
import json
from pathlib import Path

VERSION = "1"


def fields(names, prefix=""):
    return {name: [(prefix + name,)] for name in names.split()}


def contract(name):
    schema = json.loads((Path(__file__).parent / "contracts" / (name + ".schema.json")).read_text())
    props = dict(schema.get("properties", {}))
    for part in schema.get("oneOf", []):
        props.update(part.get("properties", {}))
    return list(props)


SALES = fields(" ".join(contract("sale_event")))
for entity, schema in (
    ("product", "products"),
    ("selling_location", "locations"),
    ("fulfillment_location", "locations"),
    ("customer", "customers"),
    ("membership", "memberships"),
    ("promotion", "promotions"),
):
    SALES.update(
        {
            f"context_{entity}_{key}": [(f"source_context.{entity}.{key}",)]
            for key in contract(schema)
        }
    )
SALES.update(
    {
        "product_name": [("source_context.product.product_name",)],
        "brand": [("source_context.product.brand",)],
        "category": [("source_context.product.category",)],
        "selling_location_name": [("source_context.selling_location.location_name",)],
        "fulfillment_location_name": [("source_context.fulfillment_location.location_name",)],
        "customer_name": [("source_context.customer.full_name",)],
        "promotion_name": [("source_context.promotion.promotion_name",)],
    }
)
CDC_HEADER = fields(
    "record_id record_kind capture_instance snapshot_boundary_lsn source_epoch source_system"
)
CDC_BALANCE = {
    **CDC_HEADER,
    **fields(
        "location_id product_id on_hand_qty reserved_qty unit_cost last_movement_seq updated_at row_version",
        "raw_payload.",
    ),
}
CDC_MOVE = {
    **CDC_HEADER,
    **fields(
        "movement_id location_id product_id movement_seq effective_ts movement_type signed_qty unit_cost sale_id sale_line_no return_id return_line_no receipt_id receipt_line_no transfer_id adjustment_reason",
        "raw_payload.",
    ),
}
for spec in (CDC_BALANCE, CDC_MOVE):
    spec.update(
        {
            name: [("raw_payload.__$" + raw,)]
            for name, raw in (
                ("operation", "operation"),
                ("start_lsn", "start_lsn"),
                ("seqval", "seqval"),
                ("update_mask", "update_mask"),
                ("command_id", "command_id"),
            )
        }
    )
API = fields(
    "http_status fetched_at url request_url request_id source_system source_epoch attempt body_text body_base64 error capture_mode"
)
PRODUCT = {
    **API,
    "original_capture": [("original_capture",)],
    "http_status": [("http_status",), ("original_capture.validation.http_status",)],
    "barcode": [
        ("original_capture.barcode",),
        ("original_capture.final_response.product.code",),
        ("barcode",),
        ("body_text", "product.code"),
    ],
    "product_json": [("original_capture.final_response.product",), ("body_text", "product")],
    "product_name": [
        ("original_capture.final_response.product.product_name",),
        ("body_text", "product.product_name"),
    ],
    "brand": [("original_capture.final_response.product.brands",), ("body_text", "product.brands")],
    "categories_tags": [
        ("original_capture.final_response.product.categories_tags",),
        ("body_text", "product.categories_tags"),
    ],
    "api_status": [("original_capture.final_response.status",), ("body_text", "status")],
}
MEMBERSHIP = {
    **API,
    "page": [("body_text", "page")],
    "has_more": [("body_text", "has_more")],
    "customer_records": [("body_text", "data")],
}
SPECS = {
    "store_sale_lines": SALES,
    "online_sale_events": SALES,
    "inventory_balance_cdc": CDC_BALANCE,
    "inventory_movement_cdc": CDC_MOVE,
    "api_product_responses": PRODUCT,
    "api_customer_membership": MEMBERSHIP,
    "source_control_totals": fields(
        "selling_location_id channel business_date line_count basket_count sale_net_ex_tax"
    ),
    "loyalty_ledger": fields(
        "loyalty_entry_id membership_id entry_type points_delta posted_at sale_id sale_line_no return_id return_line_no rule_version"
    ),
    "physical_counts": fields(
        "count_id line_no count_version location_id product_id count_ts cutoff_movement_seq physical_qty observed_by"
    ),
    "return_lines": fields(
        "return_id line_no original_sale_id original_sale_line_no customer_id return_location_id return_channel return_ts business_date reason_code status quantity refund_ex_tax tax_refund refund_total disposition points_reversed"
    ),
}


def columns_for(table):
    from retail.bronze import COLUMNS

    return (
        COLUMNS + list(SPECS.get(table, {})) + (["_projection_version"] if table in SPECS else [])
    )


def sql_expression(paths, root="raw_payload"):
    expressions = []
    for chain in paths:
        value = root
        for path in chain:
            value = f"get_json_object({value}, '$.{path}')"
        expressions.append(value)
    return expressions[0] if len(expressions) == 1 else "coalesce(" + ",".join(expressions) + ")"


def text_value(value):
    if value is None:
        return None
    return (
        value
        if isinstance(value, str)
        else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    )


def project(table, row):
    if table not in SPECS:
        return row
    try:
        body = json.loads(row["raw_payload"])
    except (ValueError, TypeError):
        body = None
    result = dict(row)
    for name, paths in SPECS[table].items():
        found = None
        for chain in paths:
            value = body
            for path in chain:
                for key in path.split("."):
                    if isinstance(value, str):
                        try:
                            value = json.loads(value)
                        except ValueError:
                            value = None
                    value = value.get(key) if isinstance(value, dict) else None
            if value is not None:
                found = value
                break
        result[name] = text_value(found)
    result["_projection_version"] = VERSION
    return result


def consistent(table, row):
    if row.get("_projection_version") is None:
        return True  # Old unexpanded local fixtures remain valid inputs.
    if row["_projection_version"] != VERSION:
        return False
    expected = project(table, row)
    for key in SPECS.get(table, {}):
        a, b = row.get(key), expected[key]
        if a == b:
            continue
        try:
            if (
                isinstance(a, str)
                and isinstance(b, str)
                and a[:1] in ("{", "[")
                and b[:1] in ("{", "[")
                and json.loads(a) == json.loads(b)
            ):
                continue
        except ValueError:
            pass
        return False
    return True


def spark_project(frame, table):
    from pyspark.sql import functions as f

    return frame.select(
        "*",
        *[f.expr(sql_expression(paths)).alias(name) for name, paths in SPECS[table].items()],
        f.lit(VERSION).alias("_projection_version"),
    )


def local_backfill(path, table):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    dt = DeltaTable(str(path))
    if set(columns_for(table)) <= set(dt.schema().to_arrow().names):
        return False
    original = dt.to_pyarrow_table()
    old = original.to_pylist()
    values = [project(table, r) for r in old]
    schema = pa.schema(
        list(original.schema)
        + [pa.field(c, pa.string()) for c in columns_for(table) if c not in original.schema.names]
    )
    write_deltalake(
        str(path),
        pa.Table.from_pylist(values, schema=schema),
        mode="overwrite",
        schema_mode="overwrite",
    )
    return True


def raw_fingerprint(frame):
    from pyspark.sql import functions as f

    from retail.bronze import COLUMNS

    hashes = sorted(
        r.h
        for r in frame.select(
            f.sha2(f.to_json(f.struct(*COLUMNS), options={"ignoreNullFields": "false"}), 256).alias(
                "h"
            )
        ).collect()
    )
    return {"rows": len(hashes), "sha256": hashlib.sha256("".join(hashes).encode()).hexdigest()}
