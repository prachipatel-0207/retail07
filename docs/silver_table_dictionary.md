# Silver table dictionary and lineage

Generated from `src/retail/silver_schema.py` by `scripts/checks/generate_silver_dictionary.py`. Current DEV catalog: `retail_dev`.

Every section documents the current view `retail_dev.silver.<name>` and its typed physical table `retail_dev.silver_storage.<name>`. The physical table adds `_publication_id STRING`; its actual storage key is publication ID plus the logical PK below. Unchanged table partitions are reused through silver_control.publication_tables; obsolete live partitions are pruned after promotion. The global publication ID can differ from the per-table storage identity. SCD business history remains in the current dimension dataset.

PK = logical primary key; SK = deterministic surrogate key; FK = application-validated foreign key. Delta does not automatically enforce SQL Server-style relational FKs. Identifiers ending `_id` are source natural/business identities unless explicitly described otherwise. Nullable lineage/optional-parent fields remain NULL when not applicable.

Bronze column definitions and the current ten input tables: [bronze_table_dictionary.md](bronze_table_dictionary.md). Flow, run commands, quality/SCD and publication behavior: [databricks_silver.md](databricks_silver.md). SQL operational roles: [sql_server_roles.md](sql_server_roles.md).

## dim_product

**Source:** ADLS products.ndjson; validated embedded product snapshots in Bronze sale lines/events.

**Grain / keys:** One product SCD version; PK product_sk; natural key product_id + effective_from_utc.

SCD2 brand/category/unit_of_measure/is_active; Type1 sku/barcode/product_name. API catalog is separate.

| Column | Delta type | Meaning |
|---|---|---|
| product_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_id | STRING | Source business identity for product. |
| sku | STRING | Sku. |
| barcode | STRING | Barcode. |
| product_name | STRING | Product name. |
| brand | STRING | Brand. |
| category | STRING | Category. |
| unit_of_measure | STRING | Unit of measure. |
| is_active | BOOLEAN | Is active. |
| effective_from_utc | TIMESTAMP | Inclusive source-effective SCD start. |
| effective_to_utc | TIMESTAMP | Exclusive SCD end; NULL for the open interval. |
| is_current | BOOLEAN | Whether this SCD version is the current version. |
| attribute_hash | STRING | Hash of Type2 attributes used to detect changes. |

## dim_store

**Source:** ADLS locations.ndjson; embedded selling/fulfillment location snapshots.

**Grain / keys:** One location SCD version; PK store_sk; natural key location_id + effective_from_utc.

Contains STORE and WAREHOUSE. SCD2 type/region/status/open/close; descriptive name/code/timezone Type1.

| Column | Delta type | Meaning |
|---|---|---|
| store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| location_id | STRING | Source business identity for location. |
| location_code | STRING | Location code. |
| location_name | STRING | Location name. |
| location_type | STRING | Location type. |
| region | STRING | Region. |
| time_zone | STRING | Time zone. |
| open_date | DATE | Calendar open date. |
| close_date | DATE | Calendar close date. |
| is_active | BOOLEAN | Is active. |
| effective_from_utc | TIMESTAMP | Inclusive source-effective SCD start. |
| effective_to_utc | TIMESTAMP | Exclusive SCD end; NULL for the open interval. |
| is_current | BOOLEAN | Whether this SCD version is the current version. |
| attribute_hash | STRING | Hash of Type2 attributes used to detect changes. |

## dim_customer

**Source:** ADLS customers.ndjson + memberships.ndjson; Bronze api_customer_membership; embedded customer/membership sale snapshots.

**Grain / keys:** One customer/membership-state SCD version; PK customer_sk.

SCD2 membership/tier/status/enrollment; name/email Type1; anonymous key 0. Points remain in membership/ledger measures.

| Column | Delta type | Meaning |
|---|---|---|
| customer_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| customer_id | STRING | Source business identity for customer. |
| full_name | STRING | Full name. |
| email | STRING | Email. |
| is_active | BOOLEAN | Is active. |
| membership_id | STRING | Source business identity for membership. |
| enrolled_at | TIMESTAMP | UTC enrolled at. |
| loyalty_tier | STRING | Loyalty tier. |
| effective_from_utc | TIMESTAMP | Inclusive source-effective SCD start. |
| effective_to_utc | TIMESTAMP | Exclusive SCD end; NULL for the open interval. |
| is_current | BOOLEAN | Whether this SCD version is the current version. |
| attribute_hash | STRING | Hash of Type2 attributes used to detect changes. |

## dim_promotion

**Source:** ADLS promotions.ndjson; embedded promotion snapshots.

**Grain / keys:** One explicit promotion rule version; PK promotion_sk; natural promotion_id + rule_version.

Changed business rules require a new rule_version; no-promotion key 0.

| Column | Delta type | Meaning |
|---|---|---|
| promotion_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| promotion_id | STRING | Source business identity for promotion. |
| rule_version | INT | Rule version. |
| promotion_name | STRING | Promotion name. |
| promotion_type | STRING | Promotion type. |
| discount_pct | DECIMAL(18,2) | Discount pct as exact decimal. |
| valid_from | TIMESTAMP | UTC valid from. |
| valid_to | TIMESTAMP | UTC valid to. |
| eligible_channel | STRING | Eligible channel. |
| minimum_line_gross | DECIMAL(18,2) | Minimum line gross as exact decimal. |
| maximum_line_discount | DECIMAL(18,2) | Maximum line discount as exact decimal. |
| status | STRING | Status. |
| effective_from_utc | TIMESTAMP | Inclusive source-effective SCD start. |
| effective_to_utc | TIMESTAMP | Exclusive SCD end; NULL for the open interval. |
| is_current | BOOLEAN | Whether this SCD version is the current version. |
| attribute_hash | STRING | Hash of Type2 attributes used to detect changes. |

## dim_date

**Source:** Derived from accepted fact/movement business dates.

**Grain / keys:** One India calendar date; PK date_sk (YYYYMMDD).

Calendar attributes; referenced by dated facts and movement/loyalty outputs.

| Column | Delta type | Meaning |
|---|---|---|
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| calendar_date | DATE | Calendar calendar date. |
| year | INT | Year. |
| month | INT | Month. |
| day | INT | Day. |
| day_of_week | INT | Day of week. |

## dim_channel

**Source:** Fixed retailer channel mapping.

**Grain / keys:** One channel; PK channel_sk; STORE=1, ONLINE=2.

Describes sales/return channels, not stock locations.

| Column | Delta type | Meaning |
|---|---|---|
| channel_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| channel_code | STRING | Channel code. |

## promotion_eligibility

**Source:** ADLS promotion_products.ndjson resolved with valid promotion versions.

**Grain / keys:** One eligible promotion version/product pair; composite PK promotion_sk + product_id.

promotion_sk references dim_promotion; product_id is retailer natural key. Validates discounted sale eligibility.

| Column | Delta type | Meaning |
|---|---|---|
| promotion_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_id | STRING | Source business identity for product. |

## product_catalog

**Source:** Bronze api_product_responses (cached/live Open Food Facts observations).

**Grain / keys:** Latest valid product API observation per barcode; PK barcode.

HTTP/body/name/barcode checks. External catalog does not replace retailer product pricing or SKU identity.

| Column | Delta type | Meaning |
|---|---|---|
| barcode | STRING | Barcode. |
| product_name | STRING | Product name. |
| brand | STRING | Brand. |
| category | STRING | Category. |
| observed_at | TIMESTAMP | UTC time the external/reference observation was made. |
| source_ingest_id | STRING | Lineage to the raw Bronze envelope _ingest_id, or verified ADLS reference file-line identity. |
| capture_mode | STRING | Whether the observation came from the configured cache/live capture mode. |

## customer_membership

**Source:** Bronze api_customer_membership; ADLS memberships.ndjson; embedded membership observations.

**Grain / keys:** Latest valid observation per membership_id; PK membership_id.

customer_id identifies the owner; points_balance is last-known observed API/source balance, not recomputed from partial cloud deliveries.

| Column | Delta type | Meaning |
|---|---|---|
| membership_id | STRING | Source business identity for membership. |
| customer_id | STRING | Source business identity for customer. |
| tier | STRING | Tier. |
| points_balance | BIGINT | Last-known observed membership points balance. |
| enrolled_at | TIMESTAMP | UTC enrolled at. |
| tier_effective_at | TIMESTAMP | UTC tier effective at. |
| observed_at | TIMESTAMP | UTC time the external/reference observation was made. |

## fact_sales

**Source:** Bronze store_sale_lines + online_sale_events; source_control_totals validates offline deliveries.

**Grain / keys:** One sale_id + line_no at latest accepted revision; PK sale_line_sk.

Dimension FKs: channel_sk, selling_store_sk, fulfillment_store_sk, product_sk, customer_sk, promotion_sk, date_sk. Monetary equations and complete basket checks before acceptance.

| Column | Delta type | Meaning |
|---|---|---|
| sale_line_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| sale_id | STRING | Source business identity for sale. |
| line_no | INT | Line no. |
| revision | INT | Source correction/revision number; highest valid revision wins. |
| event_id | STRING | Source business identity for event. |
| channel_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| selling_store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| fulfillment_store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| customer_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| promotion_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| sale_ts | TIMESTAMP | UTC sale ts. |
| business_date | DATE | India business date derived from the UTC event. |
| product_id | STRING | Source business identity for product. |
| selling_location_id | STRING | Source business identity for selling location. |
| fulfillment_location_id | STRING | Source business identity for fulfillment location. |
| customer_id | STRING | Source business identity for customer. |
| promotion_id | STRING | Source business identity for promotion. |
| promotion_rule_version | INT | Promotion rule version. |
| quantity | INT | Quantity. |
| unit_price | DECIMAL(18,2) | Unit price as exact decimal. |
| unit_cost_at_sale | DECIMAL(18,4) | Frozen source cost when the sale happened, for margin analysis. |
| gross_amount | DECIMAL(18,2) | Gross amount as exact decimal. |
| discount_amount | DECIMAL(18,2) | Discount amount as exact decimal. |
| net_amount_ex_tax | DECIMAL(18,2) | Net amount ex tax as exact decimal. |
| tax_amount | DECIMAL(18,2) | Tax amount as exact decimal. |
| total_amount | DECIMAL(18,2) | Total amount as exact decimal. |
| points_earned | BIGINT | Source points earned on this accepted purchase line. |
| currency | STRING | Currency. |
| source_ingest_id | STRING | Lineage to the raw Bronze envelope _ingest_id, or verified ADLS reference file-line identity. |

## inventory_current

**Source:** Bronze inventory_balance_cdc bootstrap + ordered CDC, reconciled against inventory_movement_cdc.

**Grain / keys:** One location_id + product_id; composite PK location_id + product_id.

Latest accepted state; available_qty=on_hand_qty-reserved_qty; delete flag retained. Sales do not subtract stock here again.

| Column | Delta type | Meaning |
|---|---|---|
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| on_hand_qty | BIGINT | Accepted book stock units. |
| reserved_qty | BIGINT | Reserved qty. |
| available_qty | BIGINT | On-hand minus reserved stock units. |
| unit_cost | DECIMAL(18,4) | Unit cost as exact decimal. |
| last_movement_seq | BIGINT | Last fully reconciled movement sequence for this stock key. |
| source_updated_at | TIMESTAMP | UTC source state update time. |
| source_lsn | STRING | Source SQL CDC log sequence number. |
| source_record_id | STRING | Stable source CDC record identity, not ingestion position. |
| is_deleted | BOOLEAN | Is deleted. |

## inventory_history

**Source:** Bronze inventory_balance_cdc accepted snapshot/insert/update before/update after/delete images.

**Grain / keys:** One accepted source_record_id; PK source_record_id.

operation: 0 bootstrap, 1 delete, 2 insert, 3 before update, 4 after update. LSN/seqval retain source order.

| Column | Delta type | Meaning |
|---|---|---|
| source_record_id | STRING | Stable source CDC record identity, not ingestion position. |
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| record_kind | STRING | Record kind. |
| operation | INT | Operation. |
| source_lsn | STRING | Source SQL CDC log sequence number. |
| seqval | STRING | SQL CDC within-transaction ordering value. |
| on_hand_qty | BIGINT | Accepted book stock units. |
| reserved_qty | BIGINT | Reserved qty. |
| unit_cost | DECIMAL(18,4) | Unit cost as exact decimal. |
| last_movement_seq | BIGINT | Last fully reconciled movement sequence for this stock key. |
| source_updated_at | TIMESTAMP | UTC source state update time. |

## inventory_movements

**Source:** Bronze inventory_movement_cdc bootstrap and native CDC inserts.

**Grain / keys:** One immutable movement_id; PK movement_id; per location/product movement_seq.

FK store_sk/product_sk/date_sk. Signed units cover opening, sale, return, receipt and adjustments. Complete contiguous prefixes gate stock acceptance.

| Column | Delta type | Meaning |
|---|---|---|
| movement_id | STRING | Source business identity for movement. |
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| movement_seq | BIGINT | Contiguous stock-key movement order. |
| effective_ts | TIMESTAMP | UTC effective ts. |
| movement_type | STRING | Movement type. |
| signed_qty | BIGINT | Signed qty. |
| unit_cost | DECIMAL(18,4) | Unit cost as exact decimal. |
| sale_id | STRING | Source business identity for sale. |
| sale_line_no | INT | Sale line no. |
| return_id | STRING | Source business identity for return. |
| return_line_no | INT | Return line no. |
| receipt_id | STRING | Source business identity for receipt. |
| receipt_line_no | INT | Receipt line no. |
| transfer_id | STRING | Source business identity for transfer. |
| adjustment_reason | STRING | Adjustment reason. |
| source_record_id | STRING | Stable source CDC record identity, not ingestion position. |

## inventory_policies

**Source:** ADLS inventory_policies.ndjson, validated with products/locations/suppliers.ndjson.

**Grain / keys:** Latest policy per location_id + product_id; composite PK.

Natural-key references to product/location/supplier. Policy is descriptive analytics input; replenishment writes happen only in SQL source.

| Column | Delta type | Meaning |
|---|---|---|
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| target_stock_qty | INT | Target stock qty. |
| reorder_fraction | DECIMAL(18,4) | Reorder fraction as exact decimal. |
| lead_time_minutes | INT | Lead time minutes. |
| preferred_supplier_id | STRING | Source business identity for preferred supplier. |
| is_enabled | BOOLEAN | Is enabled. |
| updated_at | TIMESTAMP | UTC updated at. |

## inventory_counts

**Source:** Bronze physical_counts + accepted movement cutoff.

**Grain / keys:** Latest count_version per count_id + line_no; composite PK count_id + line_no.

book_qty from movement prefix; variance_qty=physical_qty-book_qty. No source observation means no invented count.

| Column | Delta type | Meaning |
|---|---|---|
| count_id | STRING | Source business identity for count. |
| line_no | INT | Line no. |
| count_version | INT | Count version. |
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| count_ts | TIMESTAMP | UTC count ts. |
| cutoff_movement_seq | BIGINT | Movement sequence observed by the physical count. |
| book_qty | BIGINT | Book qty. |
| physical_qty | BIGINT | Observed physical quantity; never fabricated from book stock. |
| variance_qty | BIGINT | Observed physical units minus book units; NULL when unobserved. |
| observed_by | STRING | Observed by. |

## fact_inventory

**Source:** Accepted inventory_movements/history, optional inventory_counts, effective dimensions.

**Grain / keys:** One location/product/India daily closing cutoff; PK inventory_snapshot_sk.

FK store_sk/product_sk/date_sk. Inventory_value=closing_qty*unit_cost. Physical-count fields remain NULL without an observed count; stock is semi-additive across time.

| Column | Delta type | Meaning |
|---|---|---|
| inventory_snapshot_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| location_id | STRING | Source business identity for location. |
| product_id | STRING | Source business identity for product. |
| store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| snapshot_ts | TIMESTAMP | UTC snapshot ts. |
| on_hand_qty | BIGINT | Accepted book stock units. |
| unit_cost | DECIMAL(18,4) | Unit cost as exact decimal. |
| inventory_value | DECIMAL(18,2) | Inventory value as exact decimal. |
| book_qty_at_count | BIGINT | Book qty at count. |
| physical_qty | BIGINT | Observed physical quantity; never fabricated from book stock. |
| variance_qty | BIGINT | Observed physical units minus book units; NULL when unobserved. |
| count_id | STRING | Source business identity for count. |

## fact_returns

**Source:** Bronze return_lines matched to accepted fact_sales.

**Grain / keys:** One return_id + line_no at latest accepted revision; PK return_line_sk.

FK original_sale_line_sk plus return/original store, product, customer, promotion, channel and date SKs. Cumulative returned quantity/refund/points are checked.

| Column | Delta type | Meaning |
|---|---|---|
| return_line_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| return_id | STRING | Source business identity for return. |
| line_no | INT | Line no. |
| revision | INT | Source correction/revision number; highest valid revision wins. |
| original_sale_line_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| original_sale_id | STRING | Source business identity for original sale. |
| original_sale_line_no | INT | Original sale line no. |
| return_store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| original_selling_store_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| product_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| customer_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| promotion_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| channel_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| return_ts | TIMESTAMP | UTC return ts. |
| quantity | INT | Quantity. |
| refund_ex_tax | DECIMAL(18,2) | Refund ex tax as exact decimal. |
| tax_refund | DECIMAL(18,2) | Tax refund as exact decimal. |
| refund_total | DECIMAL(18,2) | Refund total as exact decimal. |
| points_reversed | BIGINT | Source points reversed for this return line. |
| disposition | STRING | Disposition. |
| reason_code | STRING | Reason code. |
| source_ingest_id | STRING | Lineage to the raw Bronze envelope _ingest_id, or verified ADLS reference file-line identity. |

## loyalty_ledger

**Source:** Bronze loyalty_ledger matched to accepted sales/returns and memberships.

**Grain / keys:** One immutable loyalty_entry_id; PK loyalty_entry_id.

FK customer_sk, sale_line_sk or return_line_sk, date_sk. Source EARN/REVERSAL posting checked against original transaction. Independent of observed API points_balance.

| Column | Delta type | Meaning |
|---|---|---|
| loyalty_entry_id | STRING | Source business identity for loyalty entry. |
| membership_id | STRING | Source business identity for membership. |
| customer_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| sale_line_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| return_line_sk | BIGINT | Dimension/fact surrogate key; see the table key mapping above. |
| date_sk | INT | Dimension/fact surrogate key; see the table key mapping above. |
| entry_type | STRING | Entry type. |
| points_delta | BIGINT | Signed immutable loyalty posting. |
| rule_version | INT | Rule version. |
| posted_at | TIMESTAMP | UTC posted at. |

## quarantine_records

**Source:** Any failed logical Bronze/reference record or API child; previous publication + correction journal.

**Grain / keys:** One epoch-scoped logical source identity; PK quarantine_id.

Source payload/provenance and child_key retained. PENDING/REPROCESSED/REJECTED and attempt counts survive builds.

| Column | Delta type | Meaning |
|---|---|---|
| quarantine_id | STRING | Source business identity for quarantine. |
| bronze_table | STRING | Logical input label: a physical Bronze table for transactions/API/CDC, or a virtual reference-file adapter label for ADLS masters; not evidence of a master Bronze table. |
| source_ingest_id | STRING | Lineage to the raw Bronze envelope _ingest_id, or verified ADLS reference file-line identity. |
| child_key | STRING | Child key. |
| source_type | STRING | Source mechanism: api, batch, stream or cdc; reference snapshots belong to batch. |
| source_system | STRING | Named originating operational/API system. |
| batch_id | STRING | Source business identity for batch. |
| original_raw_payload | STRING | Unmodified source JSON retained for audit. |
| candidate_payload | STRING | JSON record currently evaluated, possibly with an audited correction. |
| failed_rule | STRING | Stable machine-readable quality rule code. |
| failure_reason | STRING | Human-readable rule failure detail. |
| status | STRING | Status. |
| first_seen | TIMESTAMP | UTC time first quarantined. |
| last_attempt | TIMESTAMP | UTC time of latest evaluation. |
| reprocess_attempts | INT | Number of subsequent evaluations after first quarantine creation. |
| correction_id | STRING | ID of audited correction applied to this record, when present. |
| resolved_at | TIMESTAMP | UTC time accepted by a later reprocessing attempt. |

## quarantine_corrections

**Source:** silver_control.correction_log accepted audited correction requests.

**Grain / keys:** One correction ID; PK correction_id.

quarantine_id identifies the failed logical record. All historical accepted corrections retained; only latest applicable override is used.

| Column | Delta type | Meaning |
|---|---|---|
| correction_id | STRING | ID of audited correction applied to this record, when present. |
| quarantine_id | STRING | Source business identity for quarantine. |
| corrected_payload | STRING | Corrected payload. |
| reason | STRING | Reason. |
| created_at | TIMESTAMP | UTC created at. |

## dq_metrics

**Source:** Shared model counters and input freshness observations.

**Grain / keys:** One metric name per publication; PK metric.

Row counts, deduplication, failed/pending checks and source freshness; details carries JSON for structured freshness.

| Column | Delta type | Meaning |
|---|---|---|
| metric | STRING | Metric. |
| metric_value | BIGINT | Metric value. |
| details | STRING | Details. |

## Publication control tables

`silver_control.current`: slot STRING (logical PK, always current), source_epoch STRING, publication_id STRING, published_at TIMESTAMP. One pointer exposes one complete Silver publication.

`silver_control.publication_runs`: publication_id STRING, source_epoch STRING, status STRING, recorded_at TIMESTAMP, details STRING (JSON). Grain: build lifecycle event; STARTED/VALIDATED/PUBLISHED/FAILED. Details contain pinned input versions, row counts, hashes, quality and freshness.

`silver_control.correction_log`: id STRING (logical correction PK), quarantine_id STRING, payload STRING (corrected JSON), reason STRING, created_at STRING (UTC ISO timestamp), source_epoch STRING. Append-only idempotent accepted requests. `quarantine_corrections` projects this into the current typed publication.

`silver_control.publication_tables`: publication_id STRING, table_name STRING, storage_publication_id STRING, business_hash STRING, row_count BIGINT. Logical key publication_id/table_name; maps each complete publication to reused or newly written table data. Historical mapping/audit rows remain, while obsolete live data partitions are pruned.

No supplier dimension is published in this Silver scope: suppliers.ndjson validates inventory policy preferred_supplier_id. Products/locations/customers/memberships/promotions/eligibility/policies are read directly from ADLS. The old inventory_balances reference file is retained as raw seed evidence, but Silver inventory initialization uses the native CDC bootstrap instead.
