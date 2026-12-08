"""Explicit typed schemas for the local Silver publication."""

from datetime import datetime, timezone
from decimal import Decimal

SCD = "effective_from_utc:timestamp effective_to_utc:timestamp is_current:bool attribute_hash:str"
SCHEMAS = {
    "dim_product": f"product_sk:long product_id:str sku:str barcode:str product_name:str brand:str category:str unit_of_measure:str is_active:bool {SCD}",
    "dim_store": f"store_sk:long location_id:str location_code:str location_name:str location_type:str region:str time_zone:str open_date:date close_date:date is_active:bool {SCD}",
    "dim_customer": f"customer_sk:long customer_id:str full_name:str email:str is_active:bool membership_id:str enrolled_at:timestamp loyalty_tier:str {SCD}",
    "dim_promotion": f"promotion_sk:long promotion_id:str rule_version:int promotion_name:str promotion_type:str discount_pct:money valid_from:timestamp valid_to:timestamp eligible_channel:str minimum_line_gross:money maximum_line_discount:money status:str {SCD}",
    "dim_date": "date_sk:int calendar_date:date year:int month:int day:int day_of_week:int",
    "dim_channel": "channel_sk:long channel_code:str",
    "promotion_eligibility": "promotion_sk:long product_id:str",
    "product_catalog": "barcode:str product_name:str brand:str category:str observed_at:timestamp source_ingest_id:str capture_mode:str",
    "customer_membership": "membership_id:str customer_id:str tier:str points_balance:long enrolled_at:timestamp tier_effective_at:timestamp observed_at:timestamp",
    "fact_sales": "sale_line_sk:long sale_id:str line_no:int revision:int event_id:str channel_sk:long selling_store_sk:long fulfillment_store_sk:long product_sk:long customer_sk:long promotion_sk:long date_sk:int sale_ts:timestamp business_date:date product_id:str selling_location_id:str fulfillment_location_id:str customer_id:str promotion_id:str promotion_rule_version:int quantity:int unit_price:money unit_cost_at_sale:cost gross_amount:money discount_amount:money net_amount_ex_tax:money tax_amount:money total_amount:money points_earned:long currency:str source_ingest_id:str",
    "inventory_current": "location_id:str product_id:str on_hand_qty:long reserved_qty:long available_qty:long unit_cost:cost last_movement_seq:long source_updated_at:timestamp source_lsn:str source_record_id:str is_deleted:bool",
    "inventory_history": "source_record_id:str location_id:str product_id:str record_kind:str operation:int source_lsn:str seqval:str on_hand_qty:long reserved_qty:long unit_cost:cost last_movement_seq:long source_updated_at:timestamp",
    "inventory_movements": "movement_id:str location_id:str product_id:str store_sk:long product_sk:long date_sk:int movement_seq:long effective_ts:timestamp movement_type:str signed_qty:long unit_cost:cost sale_id:str sale_line_no:int return_id:str return_line_no:int receipt_id:str receipt_line_no:int transfer_id:str adjustment_reason:str source_record_id:str",
    "inventory_policies": "location_id:str product_id:str target_stock_qty:int reorder_fraction:cost lead_time_minutes:int preferred_supplier_id:str is_enabled:bool updated_at:timestamp",
    "inventory_counts": "count_id:str line_no:int count_version:int location_id:str product_id:str count_ts:timestamp cutoff_movement_seq:long book_qty:long physical_qty:long variance_qty:long observed_by:str",
    "fact_inventory": "inventory_snapshot_sk:long location_id:str product_id:str store_sk:long product_sk:long date_sk:int snapshot_ts:timestamp on_hand_qty:long unit_cost:cost inventory_value:money book_qty_at_count:long physical_qty:long variance_qty:long count_id:str",
    "fact_returns": "return_line_sk:long return_id:str line_no:int revision:int original_sale_line_sk:long original_sale_id:str original_sale_line_no:int return_store_sk:long original_selling_store_sk:long product_sk:long customer_sk:long promotion_sk:long channel_sk:long date_sk:int return_ts:timestamp quantity:int refund_ex_tax:money tax_refund:money refund_total:money points_reversed:long disposition:str reason_code:str source_ingest_id:str",
    "loyalty_ledger": "loyalty_entry_id:str membership_id:str customer_sk:long sale_line_sk:long return_line_sk:long date_sk:int entry_type:str points_delta:long rule_version:int posted_at:timestamp",
    "quarantine_records": "quarantine_id:str bronze_table:str source_ingest_id:str child_key:str source_type:str source_system:str batch_id:str original_raw_payload:str candidate_payload:str failed_rule:str failure_reason:str status:str first_seen:timestamp last_attempt:timestamp reprocess_attempts:int correction_id:str resolved_at:timestamp",
    "quarantine_corrections": "correction_id:str quarantine_id:str corrected_payload:str reason:str created_at:timestamp",
    "dq_metrics": "metric:str metric_value:long details:str",
}


def arrow_table(name, rows, include_rows=False):
    import pyarrow as pa

    types = {
        "str": pa.string(),
        "long": pa.int64(),
        "int": pa.int32(),
        "bool": pa.bool_(),
        "timestamp": pa.timestamp("us", tz="UTC"),
        "date": pa.date32(),
        "money": pa.decimal128(18, 2),
        "cost": pa.decimal128(18, 4),
    }
    fields = [piece.split(":") for piece in SCHEMAS[name].split()]
    schema = pa.schema([pa.field(key, types[kind]) for key, kind in fields])
    converted = []
    for row in rows:
        result = {}
        for key, kind in fields:
            value = row.get(key)
            if value is not None:
                if kind in {"money", "cost"}:
                    value = Decimal(str(value)).quantize(
                        Decimal("0.01" if kind == "money" else "0.0001")
                    )
                elif kind == "timestamp" and isinstance(value, str):
                    value = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(
                        timezone.utc
                    )
                elif kind == "date" and isinstance(value, str):
                    value = datetime.fromisoformat(value).date()
            result[key] = value
        converted.append(result)
    table = pa.Table.from_pylist(converted, schema=schema)
    return (table, converted) if include_rows else table


def verify_model(tables):
    """Application-enforced PK/FK checks; local Delta does not enforce relational FKs."""
    primary = {
        "dim_product": ["product_sk"],
        "dim_store": ["store_sk"],
        "dim_customer": ["customer_sk"],
        "dim_promotion": ["promotion_sk"],
        "dim_date": ["date_sk"],
        "dim_channel": ["channel_sk"],
        "fact_sales": ["sale_line_sk"],
        "fact_returns": ["return_line_sk"],
        "fact_inventory": ["inventory_snapshot_sk"],
        "inventory_current": ["location_id", "product_id"],
        "inventory_history": ["source_record_id"],
        "inventory_movements": ["movement_id"],
        "inventory_policies": ["location_id", "product_id"],
        "inventory_counts": ["count_id", "line_no"],
        "loyalty_ledger": ["loyalty_entry_id"],
        "promotion_eligibility": ["promotion_sk", "product_id"],
        "customer_membership": ["membership_id"],
        "product_catalog": ["barcode"],
    }
    for table, fields in primary.items():
        rows = tables.get(table, [])
        if any(any(r.get(k) is None for k in fields) for r in rows):
            raise ValueError(f"Silver null primary key: {table}")
        if len({tuple(r[k] for k in fields) for r in rows}) != len(rows):
            raise ValueError(f"Silver primary key violation: {table}")
    targets = {
        "product_sk": "dim_product",
        "store_sk": "dim_store",
        "selling_store_sk": "dim_store",
        "fulfillment_store_sk": "dim_store",
        "return_store_sk": "dim_store",
        "original_selling_store_sk": "dim_store",
        "customer_sk": "dim_customer",
        "promotion_sk": "dim_promotion",
        "channel_sk": "dim_channel",
        "date_sk": "dim_date",
        "original_sale_line_sk": "fact_sales",
        "sale_line_sk": "fact_sales",
        "return_line_sk": "fact_returns",
    }
    keys = {
        t: {r[fields[0]] for r in tables.get(t, [])}
        for t, fields in primary.items()
        if len(fields) == 1
    }
    for table in [
        "fact_sales",
        "fact_returns",
        "fact_inventory",
        "inventory_movements",
        "loyalty_ledger",
    ]:
        for row in tables.get(table, []):
            for field, target in targets.items():
                if field in row and row[field] is not None and row[field] not in keys[target]:
                    raise ValueError(f"Silver foreign key violation: {table}.{field}")
