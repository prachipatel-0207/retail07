"""Regenerate the Silver schema dictionary from the actual typed schema declarations."""

from pathlib import Path

from retail.databricks_silver import SPARK_TYPES
from retail.silver_schema import SCHEMAS

ROOT = Path(__file__).resolve().parents[2]
# source, grain / PK, important references / behavior
LINEAGE = {
    "dim_product": (
        "ADLS products.ndjson; validated embedded product snapshots in Bronze sale lines/events",
        "One product SCD version; PK product_sk; natural key product_id + effective_from_utc",
        "SCD2 brand/category/unit_of_measure/is_active; Type1 sku/barcode/product_name. API catalog is separate.",
    ),
    "dim_store": (
        "ADLS locations.ndjson; embedded selling/fulfillment location snapshots",
        "One location SCD version; PK store_sk; natural key location_id + effective_from_utc",
        "Contains STORE and WAREHOUSE. SCD2 type/region/status/open/close; descriptive name/code/timezone Type1.",
    ),
    "dim_customer": (
        "ADLS customers.ndjson + memberships.ndjson; Bronze api_customer_membership; embedded customer/membership sale snapshots",
        "One customer/membership-state SCD version; PK customer_sk",
        "SCD2 membership/tier/status/enrollment; name/email Type1; anonymous key 0. Points remain in membership/ledger measures.",
    ),
    "dim_promotion": (
        "ADLS promotions.ndjson; embedded promotion snapshots",
        "One explicit promotion rule version; PK promotion_sk; natural promotion_id + rule_version",
        "Changed business rules require a new rule_version; no-promotion key 0.",
    ),
    "dim_date": (
        "Derived from accepted fact/movement business dates",
        "One India calendar date; PK date_sk (YYYYMMDD)",
        "Calendar attributes; referenced by dated facts and movement/loyalty outputs.",
    ),
    "dim_channel": (
        "Fixed retailer channel mapping",
        "One channel; PK channel_sk; STORE=1, ONLINE=2",
        "Describes sales/return channels, not stock locations.",
    ),
    "promotion_eligibility": (
        "ADLS promotion_products.ndjson resolved with valid promotion versions",
        "One eligible promotion version/product pair; composite PK promotion_sk + product_id",
        "promotion_sk references dim_promotion; product_id is retailer natural key. Validates discounted sale eligibility.",
    ),
    "product_catalog": (
        "Bronze api_product_responses (cached/live Open Food Facts observations)",
        "Latest valid product API observation per barcode; PK barcode",
        "HTTP/body/name/barcode checks. External catalog does not replace retailer product pricing or SKU identity.",
    ),
    "customer_membership": (
        "Bronze api_customer_membership; ADLS memberships.ndjson; embedded membership observations",
        "Latest valid observation per membership_id; PK membership_id",
        "customer_id identifies the owner; points_balance is last-known observed API/source balance, not recomputed from partial cloud deliveries.",
    ),
    "fact_sales": (
        "Bronze store_sale_lines + online_sale_events; source_control_totals validates offline deliveries",
        "One sale_id + line_no at latest accepted revision; PK sale_line_sk",
        "Dimension FKs: channel_sk, selling_store_sk, fulfillment_store_sk, product_sk, customer_sk, promotion_sk, date_sk. Monetary equations and complete basket checks before acceptance.",
    ),
    "inventory_current": (
        "Bronze inventory_balance_cdc bootstrap + ordered CDC, reconciled against inventory_movement_cdc",
        "One location_id + product_id; composite PK location_id + product_id",
        "Latest accepted state; available_qty=on_hand_qty-reserved_qty; delete flag retained. Sales do not subtract stock here again.",
    ),
    "inventory_history": (
        "Bronze inventory_balance_cdc accepted snapshot/insert/update before/update after/delete images",
        "One accepted source_record_id; PK source_record_id",
        "operation: 0 bootstrap, 1 delete, 2 insert, 3 before update, 4 after update. LSN/seqval retain source order.",
    ),
    "inventory_movements": (
        "Bronze inventory_movement_cdc bootstrap and native CDC inserts",
        "One immutable movement_id; PK movement_id; per location/product movement_seq",
        "FK store_sk/product_sk/date_sk. Signed units cover opening, sale, return, receipt and adjustments. Complete contiguous prefixes gate stock acceptance.",
    ),
    "inventory_policies": (
        "ADLS inventory_policies.ndjson, validated with products/locations/suppliers.ndjson",
        "Latest policy per location_id + product_id; composite PK",
        "Natural-key references to product/location/supplier. Policy is descriptive analytics input; replenishment writes happen only in SQL source.",
    ),
    "inventory_counts": (
        "Bronze physical_counts + accepted movement cutoff",
        "Latest count_version per count_id + line_no; composite PK count_id + line_no",
        "book_qty from movement prefix; variance_qty=physical_qty-book_qty. No source observation means no invented count.",
    ),
    "fact_inventory": (
        "Accepted inventory_movements/history, optional inventory_counts, effective dimensions",
        "One location/product/India daily closing cutoff; PK inventory_snapshot_sk",
        "FK store_sk/product_sk/date_sk. Inventory_value=closing_qty*unit_cost. Physical-count fields remain NULL without an observed count; stock is semi-additive across time.",
    ),
    "fact_returns": (
        "Bronze return_lines matched to accepted fact_sales",
        "One return_id + line_no at latest accepted revision; PK return_line_sk",
        "FK original_sale_line_sk plus return/original store, product, customer, promotion, channel and date SKs. Cumulative returned quantity/refund/points are checked.",
    ),
    "loyalty_ledger": (
        "Bronze loyalty_ledger matched to accepted sales/returns and memberships",
        "One immutable loyalty_entry_id; PK loyalty_entry_id",
        "FK customer_sk, sale_line_sk or return_line_sk, date_sk. Source EARN/REVERSAL posting checked against original transaction. Independent of observed API points_balance.",
    ),
    "quarantine_records": (
        "Any failed logical Bronze/reference record or API child; previous publication + correction journal",
        "One epoch-scoped logical source identity; PK quarantine_id",
        "Source payload/provenance and child_key retained. PENDING/REPROCESSED/REJECTED and attempt counts survive builds.",
    ),
    "quarantine_corrections": (
        "silver_control.correction_log accepted audited correction requests",
        "One correction ID; PK correction_id",
        "quarantine_id identifies the failed logical record. All historical accepted corrections retained; only latest applicable override is used.",
    ),
    "dq_metrics": (
        "Shared model counters and input freshness observations",
        "One metric name per publication; PK metric",
        "Row counts, deduplication, failed/pending checks and source freshness; details carries JSON for structured freshness.",
    ),
}
DESCRIPTIONS = {
    "bronze_table": "Logical input label: a physical Bronze table for transactions/API/CDC, or a virtual reference-file adapter label for ADLS masters; not evidence of a master Bronze table.",
    "source_type": "Source mechanism: api, batch, stream or cdc; reference snapshots belong to batch.",
    "source_system": "Named originating operational/API system.",
    "effective_from_utc": "Inclusive source-effective SCD start.",
    "effective_to_utc": "Exclusive SCD end; NULL for the open interval.",
    "is_current": "Whether this SCD version is the current version.",
    "attribute_hash": "Hash of Type2 attributes used to detect changes.",
    "revision": "Source correction/revision number; highest valid revision wins.",
    "source_ingest_id": "Lineage to the raw Bronze envelope _ingest_id, or verified ADLS reference file-line identity.",
    "source_record_id": "Stable source CDC record identity, not ingestion position.",
    "source_lsn": "Source SQL CDC log sequence number.",
    "seqval": "SQL CDC within-transaction ordering value.",
    "last_movement_seq": "Last fully reconciled movement sequence for this stock key.",
    "movement_seq": "Contiguous stock-key movement order.",
    "cutoff_movement_seq": "Movement sequence observed by the physical count.",
    "points_earned": "Source points earned on this accepted purchase line.",
    "points_reversed": "Source points reversed for this return line.",
    "points_delta": "Signed immutable loyalty posting.",
    "points_balance": "Last-known observed membership points balance.",
    "unit_cost_at_sale": "Frozen source cost when the sale happened, for margin analysis.",
    "business_date": "India business date derived from the UTC event.",
    "original_raw_payload": "Unmodified source JSON retained for audit.",
    "candidate_payload": "JSON record currently evaluated, possibly with an audited correction.",
    "failed_rule": "Stable machine-readable quality rule code.",
    "failure_reason": "Human-readable rule failure detail.",
    "reprocess_attempts": "Number of subsequent evaluations after first quarantine creation.",
    "first_seen": "UTC time first quarantined.",
    "last_attempt": "UTC time of latest evaluation.",
    "resolved_at": "UTC time accepted by a later reprocessing attempt.",
    "correction_id": "ID of audited correction applied to this record, when present.",
    "variance_qty": "Observed physical units minus book units; NULL when unobserved.",
    "physical_qty": "Observed physical quantity; never fabricated from book stock.",
    "on_hand_qty": "Accepted book stock units.",
    "available_qty": "On-hand minus reserved stock units.",
    "source_updated_at": "UTC source state update time.",
    "observed_at": "UTC time the external/reference observation was made.",
    "capture_mode": "Whether the observation came from the configured cache/live capture mode.",
}
text = [
    "# Silver table dictionary and lineage",
    "",
    "Generated from `src/retail/silver_schema.py` by `scripts/checks/generate_silver_dictionary.py`. Current DEV catalog: `retail_dev`.",
    "",
    "Every section documents the current view `retail_dev.silver.<name>` and its typed physical table `retail_dev.silver_storage.<name>`. The physical table adds `_publication_id STRING`; its actual storage key is publication ID plus the logical PK below. Unchanged table partitions are reused through silver_control.publication_tables; obsolete live partitions are pruned after promotion. The global publication ID can differ from the per-table storage identity. SCD business history remains in the current dimension dataset.",
    "",
    "PK = logical primary key; SK = deterministic surrogate key; FK = application-validated foreign key. Delta does not automatically enforce SQL Server-style relational FKs. Identifiers ending `_id` are source natural/business identities unless explicitly described otherwise. Nullable lineage/optional-parent fields remain NULL when not applicable.",
    "",
    "Bronze column definitions and the current ten input tables: [bronze_table_dictionary.md](bronze_table_dictionary.md). Flow, run commands, quality/SCD and publication behavior: [databricks_silver.md](databricks_silver.md). SQL operational roles: [sql_server_roles.md](sql_server_roles.md).",
    "",
]
for name, fields in SCHEMAS.items():
    source, grain, rule = LINEAGE[name]
    text += [
        f"## {name}",
        "",
        f"**Source:** {source}.",
        "",
        f"**Grain / keys:** {grain}.",
        "",
        rule,
        "",
        "| Column | Delta type | Meaning |",
        "|---|---|---|",
    ]
    for item in fields.split():
        key, kind = item.split(":")
        meaning = DESCRIPTIONS.get(key)
        if not meaning:
            if key.endswith("_sk"):
                meaning = "Dimension/fact surrogate key; see the table key mapping above."
            elif key.endswith("_id"):
                meaning = "Source business identity for " + key[:-3].replace("_", " ") + "."
            elif kind == "timestamp":
                meaning = "UTC " + key.replace("_", " ") + "."
            elif kind == "date":
                meaning = "Calendar " + key.replace("_", " ") + "."
            elif kind in ("money", "cost"):
                meaning = key.replace("_", " ").capitalize() + " as exact decimal."
            else:
                meaning = key.replace("_", " ").capitalize() + "."
        text.append(f"| {key} | {SPARK_TYPES[kind]} | {meaning} |")
    text.append("")
text += [
    "## Publication control tables",
    "",
    "`silver_control.current`: slot STRING (logical PK, always current), source_epoch STRING, publication_id STRING, published_at TIMESTAMP. One pointer exposes one complete Silver publication.",
    "",
    "`silver_control.publication_runs`: publication_id STRING, source_epoch STRING, status STRING, recorded_at TIMESTAMP, details STRING (JSON). Grain: build lifecycle event; STARTED/VALIDATED/PUBLISHED/FAILED. Details contain pinned input versions, row counts, hashes, quality and freshness.",
    "",
    "`silver_control.correction_log`: id STRING (logical correction PK), quarantine_id STRING, payload STRING (corrected JSON), reason STRING, created_at STRING (UTC ISO timestamp), source_epoch STRING. Append-only idempotent accepted requests. `quarantine_corrections` projects this into the current typed publication.",
    "",
    "`silver_control.publication_tables`: publication_id STRING, table_name STRING, storage_publication_id STRING, business_hash STRING, row_count BIGINT. Logical key publication_id/table_name; maps each complete publication to reused or newly written table data. Historical mapping/audit rows remain, while obsolete live data partitions are pruned.",
    "",
    "No supplier dimension is published in this Silver scope: suppliers.ndjson validates inventory policy preferred_supplier_id. Products/locations/customers/memberships/promotions/eligibility/policies are read directly from ADLS. The old inventory_balances reference file is retained as raw seed evidence, but Silver inventory initialization uses the native CDC bootstrap instead.",
    "",
]
(ROOT / "docs/silver_table_dictionary.md").write_text("\n".join(text), encoding="utf-8")
print("Wrote complete lineage/keys/column dictionary for", len(SCHEMAS), "Silver tables.")
