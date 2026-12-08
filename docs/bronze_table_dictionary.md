# Bronze implementation dictionary

Current model: ten transactional/API/CDC/control tables. Masters remain raw ADLS reference files and feed Silver directly. See [Silver table dictionary](silver_table_dictionary.md). This supersedes earlier draft Bronze column names. All tables are raw Delta tables; no fact/dimension joins or KPI computations occur here.

New sales source payloads use v2 with nested denormalized descriptive context;
legacy v1 remains readable. Both are preserved in raw_payload. See denormalized_sales.md.

| Table | Raw file/entity |
|---|---|
| bronze.api_customer_membership | api_customer_membership |
| bronze.api_product_responses | api_product_responses |
| bronze.inventory_balance_cdc | inventory_cdc_changes |
| bronze.inventory_movement_cdc | inventory_cdc_changes with movement capture_instance |
| bronze.loyalty_ledger | loyalty_ledger |
| bronze.online_sale_events | online_sale_events |
| bronze.physical_counts | physical_counts |
| bronze.return_lines | return_lines |
| bronze.source_control_totals | source_control_totals |
| bronze.store_sale_lines | store_sale_lines |

| Common column | Type | Purpose |
|---|---|---|
| _ingest_id | STRING | Stable delivered file-line or broker-offset identity; not a sales PK |
| raw_payload | STRING | Original NDJSON/message content; malformed records retained |
| _ingested_at | TIMESTAMP UTC | UTC ingestion timestamp |
| _source_type | STRING | api / batch / stream / cdc |
| _source_system | STRING | Origin such as RETAIL_SQL, OPEN_FOOD_FACTS or LOYALTY_API |
| _source_epoch | STRING | Source dataset incarnation |
| _batch_id | STRING | Delivery hash or streaming-query label |
| _entity | STRING | Original wire entity / file name |
| _file_path | STRING | Immutable file provenance when applicable |
| _file_sha256 | STRING | Content integrity hash |
| _line_number | BIGINT | Original 1-based physical line position |
| _topic | STRING | Broker topic/hub |
| _partition | INT | Broker partition |
| _offset | BIGINT | Broker offset |
| _parse_error | STRING | Parsing/encoding flag; never a reason to drop a Bronze row |
| _projection_version | STRING | Version of the additive business-column extraction |

No source business FK is enforced in raw tables. Source business keys are exposed as separate columns and also remain inside raw_payload; _ingest_id prevents ingesting the same delivered position twice. Duplicate business events delivered at different positions remain present for Silver deduplication. Local engine uses insert-only Delta merge; the Databricks file job uses insert-only merges and Kafka uses checkpointed micro-batches with insert-only identity merges. Live Event Hubs ingestion has been verified separately.


## Additive business columns (version 1)

All existing raw rows, `raw_payload` and ingestion metadata remain. Business columns are raw-text STRING values: malformed numeric/text values are not silently cast or dropped in Bronze. Silver retains its typed validation, SCD, deduplication, quarantine and correction rules. `_projection_version` identifies expanded rows. Silver reads the expanded schema and validates that its extracted fields agree with the original payload; mismatches enter quarantine as `BRONZE_PROJECTION`. Unknown source keys remain in `raw_payload`; large variable Open Food Facts documents also remain available in `product_json` and `original_capture`.

### `store_sale_lines`

| Added column | Source extraction |
|---|---|
| `sale_id` | `get_json_object(raw_payload, '$.sale_id')` |
| `line_no` | `get_json_object(raw_payload, '$.line_no')` |
| `sale_line_count` | `get_json_object(raw_payload, '$.sale_line_count')` |
| `channel` | `get_json_object(raw_payload, '$.channel')` |
| `selling_location_id` | `get_json_object(raw_payload, '$.selling_location_id')` |
| `fulfillment_location_id` | `get_json_object(raw_payload, '$.fulfillment_location_id')` |
| `customer_id` | `get_json_object(raw_payload, '$.customer_id')` |
| `product_id` | `get_json_object(raw_payload, '$.product_id')` |
| `sku` | `get_json_object(raw_payload, '$.sku')` |
| `quantity` | `get_json_object(raw_payload, '$.quantity')` |
| `unit_price` | `get_json_object(raw_payload, '$.unit_price')` |
| `promotion_id` | `get_json_object(raw_payload, '$.promotion_id')` |
| `promotion_rule_version` | `get_json_object(raw_payload, '$.promotion_rule_version')` |
| `gross_amount` | `get_json_object(raw_payload, '$.gross_amount')` |
| `discount_amount` | `get_json_object(raw_payload, '$.discount_amount')` |
| `net_amount_ex_tax` | `get_json_object(raw_payload, '$.net_amount_ex_tax')` |
| `tax_amount` | `get_json_object(raw_payload, '$.tax_amount')` |
| `total_amount` | `get_json_object(raw_payload, '$.total_amount')` |
| `points_earned` | `get_json_object(raw_payload, '$.points_earned')` |
| `currency` | `get_json_object(raw_payload, '$.currency')` |
| `sale_ts` | `get_json_object(raw_payload, '$.sale_ts')` |
| `business_date` | `get_json_object(raw_payload, '$.business_date')` |
| `status` | `get_json_object(raw_payload, '$.status')` |
| `revision` | `get_json_object(raw_payload, '$.revision')` |
| `schema_version` | `get_json_object(raw_payload, '$.schema_version')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `event_type` | `get_json_object(raw_payload, '$.event_type')` |
| `event_id` | `get_json_object(raw_payload, '$.event_id')` |
| `source_context` | `get_json_object(raw_payload, '$.source_context')` |
| `context_product_product_id` | `get_json_object(raw_payload, '$.source_context.product.product_id')` |
| `context_product_sku` | `get_json_object(raw_payload, '$.source_context.product.sku')` |
| `context_product_barcode` | `get_json_object(raw_payload, '$.source_context.product.barcode')` |
| `context_product_product_name` | `get_json_object(raw_payload, '$.source_context.product.product_name')` |
| `context_product_brand` | `get_json_object(raw_payload, '$.source_context.product.brand')` |
| `context_product_category` | `get_json_object(raw_payload, '$.source_context.product.category')` |
| `context_product_unit_of_measure` | `get_json_object(raw_payload, '$.source_context.product.unit_of_measure')` |
| `context_product_list_price` | `get_json_object(raw_payload, '$.source_context.product.list_price')` |
| `context_product_unit_cost` | `get_json_object(raw_payload, '$.source_context.product.unit_cost')` |
| `context_product_currency` | `get_json_object(raw_payload, '$.source_context.product.currency')` |
| `context_product_is_active` | `get_json_object(raw_payload, '$.source_context.product.is_active')` |
| `context_product_updated_at` | `get_json_object(raw_payload, '$.source_context.product.updated_at')` |
| `context_selling_location_location_id` | `get_json_object(raw_payload, '$.source_context.selling_location.location_id')` |
| `context_selling_location_location_code` | `get_json_object(raw_payload, '$.source_context.selling_location.location_code')` |
| `context_selling_location_location_name` | `get_json_object(raw_payload, '$.source_context.selling_location.location_name')` |
| `context_selling_location_location_type` | `get_json_object(raw_payload, '$.source_context.selling_location.location_type')` |
| `context_selling_location_region` | `get_json_object(raw_payload, '$.source_context.selling_location.region')` |
| `context_selling_location_time_zone` | `get_json_object(raw_payload, '$.source_context.selling_location.time_zone')` |
| `context_selling_location_open_date` | `get_json_object(raw_payload, '$.source_context.selling_location.open_date')` |
| `context_selling_location_close_date` | `get_json_object(raw_payload, '$.source_context.selling_location.close_date')` |
| `context_selling_location_is_active` | `get_json_object(raw_payload, '$.source_context.selling_location.is_active')` |
| `context_selling_location_updated_at` | `get_json_object(raw_payload, '$.source_context.selling_location.updated_at')` |
| `context_fulfillment_location_location_id` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_id')` |
| `context_fulfillment_location_location_code` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_code')` |
| `context_fulfillment_location_location_name` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_name')` |
| `context_fulfillment_location_location_type` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_type')` |
| `context_fulfillment_location_region` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.region')` |
| `context_fulfillment_location_time_zone` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.time_zone')` |
| `context_fulfillment_location_open_date` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.open_date')` |
| `context_fulfillment_location_close_date` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.close_date')` |
| `context_fulfillment_location_is_active` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.is_active')` |
| `context_fulfillment_location_updated_at` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.updated_at')` |
| `context_customer_customer_id` | `get_json_object(raw_payload, '$.source_context.customer.customer_id')` |
| `context_customer_full_name` | `get_json_object(raw_payload, '$.source_context.customer.full_name')` |
| `context_customer_email` | `get_json_object(raw_payload, '$.source_context.customer.email')` |
| `context_customer_registered_at` | `get_json_object(raw_payload, '$.source_context.customer.registered_at')` |
| `context_customer_is_active` | `get_json_object(raw_payload, '$.source_context.customer.is_active')` |
| `context_customer_updated_at` | `get_json_object(raw_payload, '$.source_context.customer.updated_at')` |
| `context_membership_membership_id` | `get_json_object(raw_payload, '$.source_context.membership.membership_id')` |
| `context_membership_customer_id` | `get_json_object(raw_payload, '$.source_context.membership.customer_id')` |
| `context_membership_enrolled_at` | `get_json_object(raw_payload, '$.source_context.membership.enrolled_at')` |
| `context_membership_tier` | `get_json_object(raw_payload, '$.source_context.membership.tier')` |
| `context_membership_tier_effective_at` | `get_json_object(raw_payload, '$.source_context.membership.tier_effective_at')` |
| `context_membership_points_balance` | `get_json_object(raw_payload, '$.source_context.membership.points_balance')` |
| `context_membership_updated_at` | `get_json_object(raw_payload, '$.source_context.membership.updated_at')` |
| `context_promotion_promotion_id` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_id')` |
| `context_promotion_rule_version` | `get_json_object(raw_payload, '$.source_context.promotion.rule_version')` |
| `context_promotion_promotion_name` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_name')` |
| `context_promotion_promotion_type` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_type')` |
| `context_promotion_discount_pct` | `get_json_object(raw_payload, '$.source_context.promotion.discount_pct')` |
| `context_promotion_valid_from` | `get_json_object(raw_payload, '$.source_context.promotion.valid_from')` |
| `context_promotion_valid_to` | `get_json_object(raw_payload, '$.source_context.promotion.valid_to')` |
| `context_promotion_eligible_channel` | `get_json_object(raw_payload, '$.source_context.promotion.eligible_channel')` |
| `context_promotion_minimum_line_gross` | `get_json_object(raw_payload, '$.source_context.promotion.minimum_line_gross')` |
| `context_promotion_maximum_line_discount` | `get_json_object(raw_payload, '$.source_context.promotion.maximum_line_discount')` |
| `context_promotion_status` | `get_json_object(raw_payload, '$.source_context.promotion.status')` |
| `context_promotion_updated_at` | `get_json_object(raw_payload, '$.source_context.promotion.updated_at')` |
| `product_name` | `get_json_object(raw_payload, '$.source_context.product.product_name')` |
| `brand` | `get_json_object(raw_payload, '$.source_context.product.brand')` |
| `category` | `get_json_object(raw_payload, '$.source_context.product.category')` |
| `selling_location_name` | `get_json_object(raw_payload, '$.source_context.selling_location.location_name')` |
| `fulfillment_location_name` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_name')` |
| `customer_name` | `get_json_object(raw_payload, '$.source_context.customer.full_name')` |
| `promotion_name` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_name')` |
### `online_sale_events`

| Added column | Source extraction |
|---|---|
| `sale_id` | `get_json_object(raw_payload, '$.sale_id')` |
| `line_no` | `get_json_object(raw_payload, '$.line_no')` |
| `sale_line_count` | `get_json_object(raw_payload, '$.sale_line_count')` |
| `channel` | `get_json_object(raw_payload, '$.channel')` |
| `selling_location_id` | `get_json_object(raw_payload, '$.selling_location_id')` |
| `fulfillment_location_id` | `get_json_object(raw_payload, '$.fulfillment_location_id')` |
| `customer_id` | `get_json_object(raw_payload, '$.customer_id')` |
| `product_id` | `get_json_object(raw_payload, '$.product_id')` |
| `sku` | `get_json_object(raw_payload, '$.sku')` |
| `quantity` | `get_json_object(raw_payload, '$.quantity')` |
| `unit_price` | `get_json_object(raw_payload, '$.unit_price')` |
| `promotion_id` | `get_json_object(raw_payload, '$.promotion_id')` |
| `promotion_rule_version` | `get_json_object(raw_payload, '$.promotion_rule_version')` |
| `gross_amount` | `get_json_object(raw_payload, '$.gross_amount')` |
| `discount_amount` | `get_json_object(raw_payload, '$.discount_amount')` |
| `net_amount_ex_tax` | `get_json_object(raw_payload, '$.net_amount_ex_tax')` |
| `tax_amount` | `get_json_object(raw_payload, '$.tax_amount')` |
| `total_amount` | `get_json_object(raw_payload, '$.total_amount')` |
| `points_earned` | `get_json_object(raw_payload, '$.points_earned')` |
| `currency` | `get_json_object(raw_payload, '$.currency')` |
| `sale_ts` | `get_json_object(raw_payload, '$.sale_ts')` |
| `business_date` | `get_json_object(raw_payload, '$.business_date')` |
| `status` | `get_json_object(raw_payload, '$.status')` |
| `revision` | `get_json_object(raw_payload, '$.revision')` |
| `schema_version` | `get_json_object(raw_payload, '$.schema_version')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `event_type` | `get_json_object(raw_payload, '$.event_type')` |
| `event_id` | `get_json_object(raw_payload, '$.event_id')` |
| `source_context` | `get_json_object(raw_payload, '$.source_context')` |
| `context_product_product_id` | `get_json_object(raw_payload, '$.source_context.product.product_id')` |
| `context_product_sku` | `get_json_object(raw_payload, '$.source_context.product.sku')` |
| `context_product_barcode` | `get_json_object(raw_payload, '$.source_context.product.barcode')` |
| `context_product_product_name` | `get_json_object(raw_payload, '$.source_context.product.product_name')` |
| `context_product_brand` | `get_json_object(raw_payload, '$.source_context.product.brand')` |
| `context_product_category` | `get_json_object(raw_payload, '$.source_context.product.category')` |
| `context_product_unit_of_measure` | `get_json_object(raw_payload, '$.source_context.product.unit_of_measure')` |
| `context_product_list_price` | `get_json_object(raw_payload, '$.source_context.product.list_price')` |
| `context_product_unit_cost` | `get_json_object(raw_payload, '$.source_context.product.unit_cost')` |
| `context_product_currency` | `get_json_object(raw_payload, '$.source_context.product.currency')` |
| `context_product_is_active` | `get_json_object(raw_payload, '$.source_context.product.is_active')` |
| `context_product_updated_at` | `get_json_object(raw_payload, '$.source_context.product.updated_at')` |
| `context_selling_location_location_id` | `get_json_object(raw_payload, '$.source_context.selling_location.location_id')` |
| `context_selling_location_location_code` | `get_json_object(raw_payload, '$.source_context.selling_location.location_code')` |
| `context_selling_location_location_name` | `get_json_object(raw_payload, '$.source_context.selling_location.location_name')` |
| `context_selling_location_location_type` | `get_json_object(raw_payload, '$.source_context.selling_location.location_type')` |
| `context_selling_location_region` | `get_json_object(raw_payload, '$.source_context.selling_location.region')` |
| `context_selling_location_time_zone` | `get_json_object(raw_payload, '$.source_context.selling_location.time_zone')` |
| `context_selling_location_open_date` | `get_json_object(raw_payload, '$.source_context.selling_location.open_date')` |
| `context_selling_location_close_date` | `get_json_object(raw_payload, '$.source_context.selling_location.close_date')` |
| `context_selling_location_is_active` | `get_json_object(raw_payload, '$.source_context.selling_location.is_active')` |
| `context_selling_location_updated_at` | `get_json_object(raw_payload, '$.source_context.selling_location.updated_at')` |
| `context_fulfillment_location_location_id` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_id')` |
| `context_fulfillment_location_location_code` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_code')` |
| `context_fulfillment_location_location_name` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_name')` |
| `context_fulfillment_location_location_type` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_type')` |
| `context_fulfillment_location_region` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.region')` |
| `context_fulfillment_location_time_zone` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.time_zone')` |
| `context_fulfillment_location_open_date` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.open_date')` |
| `context_fulfillment_location_close_date` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.close_date')` |
| `context_fulfillment_location_is_active` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.is_active')` |
| `context_fulfillment_location_updated_at` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.updated_at')` |
| `context_customer_customer_id` | `get_json_object(raw_payload, '$.source_context.customer.customer_id')` |
| `context_customer_full_name` | `get_json_object(raw_payload, '$.source_context.customer.full_name')` |
| `context_customer_email` | `get_json_object(raw_payload, '$.source_context.customer.email')` |
| `context_customer_registered_at` | `get_json_object(raw_payload, '$.source_context.customer.registered_at')` |
| `context_customer_is_active` | `get_json_object(raw_payload, '$.source_context.customer.is_active')` |
| `context_customer_updated_at` | `get_json_object(raw_payload, '$.source_context.customer.updated_at')` |
| `context_membership_membership_id` | `get_json_object(raw_payload, '$.source_context.membership.membership_id')` |
| `context_membership_customer_id` | `get_json_object(raw_payload, '$.source_context.membership.customer_id')` |
| `context_membership_enrolled_at` | `get_json_object(raw_payload, '$.source_context.membership.enrolled_at')` |
| `context_membership_tier` | `get_json_object(raw_payload, '$.source_context.membership.tier')` |
| `context_membership_tier_effective_at` | `get_json_object(raw_payload, '$.source_context.membership.tier_effective_at')` |
| `context_membership_points_balance` | `get_json_object(raw_payload, '$.source_context.membership.points_balance')` |
| `context_membership_updated_at` | `get_json_object(raw_payload, '$.source_context.membership.updated_at')` |
| `context_promotion_promotion_id` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_id')` |
| `context_promotion_rule_version` | `get_json_object(raw_payload, '$.source_context.promotion.rule_version')` |
| `context_promotion_promotion_name` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_name')` |
| `context_promotion_promotion_type` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_type')` |
| `context_promotion_discount_pct` | `get_json_object(raw_payload, '$.source_context.promotion.discount_pct')` |
| `context_promotion_valid_from` | `get_json_object(raw_payload, '$.source_context.promotion.valid_from')` |
| `context_promotion_valid_to` | `get_json_object(raw_payload, '$.source_context.promotion.valid_to')` |
| `context_promotion_eligible_channel` | `get_json_object(raw_payload, '$.source_context.promotion.eligible_channel')` |
| `context_promotion_minimum_line_gross` | `get_json_object(raw_payload, '$.source_context.promotion.minimum_line_gross')` |
| `context_promotion_maximum_line_discount` | `get_json_object(raw_payload, '$.source_context.promotion.maximum_line_discount')` |
| `context_promotion_status` | `get_json_object(raw_payload, '$.source_context.promotion.status')` |
| `context_promotion_updated_at` | `get_json_object(raw_payload, '$.source_context.promotion.updated_at')` |
| `product_name` | `get_json_object(raw_payload, '$.source_context.product.product_name')` |
| `brand` | `get_json_object(raw_payload, '$.source_context.product.brand')` |
| `category` | `get_json_object(raw_payload, '$.source_context.product.category')` |
| `selling_location_name` | `get_json_object(raw_payload, '$.source_context.selling_location.location_name')` |
| `fulfillment_location_name` | `get_json_object(raw_payload, '$.source_context.fulfillment_location.location_name')` |
| `customer_name` | `get_json_object(raw_payload, '$.source_context.customer.full_name')` |
| `promotion_name` | `get_json_object(raw_payload, '$.source_context.promotion.promotion_name')` |
### `inventory_balance_cdc`

| Added column | Source extraction |
|---|---|
| `record_id` | `get_json_object(raw_payload, '$.record_id')` |
| `record_kind` | `get_json_object(raw_payload, '$.record_kind')` |
| `capture_instance` | `get_json_object(raw_payload, '$.capture_instance')` |
| `snapshot_boundary_lsn` | `get_json_object(raw_payload, '$.snapshot_boundary_lsn')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `location_id` | `get_json_object(raw_payload, '$.raw_payload.location_id')` |
| `product_id` | `get_json_object(raw_payload, '$.raw_payload.product_id')` |
| `on_hand_qty` | `get_json_object(raw_payload, '$.raw_payload.on_hand_qty')` |
| `reserved_qty` | `get_json_object(raw_payload, '$.raw_payload.reserved_qty')` |
| `unit_cost` | `get_json_object(raw_payload, '$.raw_payload.unit_cost')` |
| `last_movement_seq` | `get_json_object(raw_payload, '$.raw_payload.last_movement_seq')` |
| `updated_at` | `get_json_object(raw_payload, '$.raw_payload.updated_at')` |
| `row_version` | `get_json_object(raw_payload, '$.raw_payload.row_version')` |
| `operation` | `get_json_object(raw_payload, '$.raw_payload.__$operation')` |
| `start_lsn` | `get_json_object(raw_payload, '$.raw_payload.__$start_lsn')` |
| `seqval` | `get_json_object(raw_payload, '$.raw_payload.__$seqval')` |
| `update_mask` | `get_json_object(raw_payload, '$.raw_payload.__$update_mask')` |
| `command_id` | `get_json_object(raw_payload, '$.raw_payload.__$command_id')` |
### `inventory_movement_cdc`

| Added column | Source extraction |
|---|---|
| `record_id` | `get_json_object(raw_payload, '$.record_id')` |
| `record_kind` | `get_json_object(raw_payload, '$.record_kind')` |
| `capture_instance` | `get_json_object(raw_payload, '$.capture_instance')` |
| `snapshot_boundary_lsn` | `get_json_object(raw_payload, '$.snapshot_boundary_lsn')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `movement_id` | `get_json_object(raw_payload, '$.raw_payload.movement_id')` |
| `location_id` | `get_json_object(raw_payload, '$.raw_payload.location_id')` |
| `product_id` | `get_json_object(raw_payload, '$.raw_payload.product_id')` |
| `movement_seq` | `get_json_object(raw_payload, '$.raw_payload.movement_seq')` |
| `effective_ts` | `get_json_object(raw_payload, '$.raw_payload.effective_ts')` |
| `movement_type` | `get_json_object(raw_payload, '$.raw_payload.movement_type')` |
| `signed_qty` | `get_json_object(raw_payload, '$.raw_payload.signed_qty')` |
| `unit_cost` | `get_json_object(raw_payload, '$.raw_payload.unit_cost')` |
| `sale_id` | `get_json_object(raw_payload, '$.raw_payload.sale_id')` |
| `sale_line_no` | `get_json_object(raw_payload, '$.raw_payload.sale_line_no')` |
| `return_id` | `get_json_object(raw_payload, '$.raw_payload.return_id')` |
| `return_line_no` | `get_json_object(raw_payload, '$.raw_payload.return_line_no')` |
| `receipt_id` | `get_json_object(raw_payload, '$.raw_payload.receipt_id')` |
| `receipt_line_no` | `get_json_object(raw_payload, '$.raw_payload.receipt_line_no')` |
| `transfer_id` | `get_json_object(raw_payload, '$.raw_payload.transfer_id')` |
| `adjustment_reason` | `get_json_object(raw_payload, '$.raw_payload.adjustment_reason')` |
| `operation` | `get_json_object(raw_payload, '$.raw_payload.__$operation')` |
| `start_lsn` | `get_json_object(raw_payload, '$.raw_payload.__$start_lsn')` |
| `seqval` | `get_json_object(raw_payload, '$.raw_payload.__$seqval')` |
| `update_mask` | `get_json_object(raw_payload, '$.raw_payload.__$update_mask')` |
| `command_id` | `get_json_object(raw_payload, '$.raw_payload.__$command_id')` |
### `api_product_responses`

| Added column | Source extraction |
|---|---|
| `http_status` | `coalesce(get_json_object(raw_payload, '$.http_status'),get_json_object(raw_payload, '$.original_capture.validation.http_status'))` |
| `fetched_at` | `get_json_object(raw_payload, '$.fetched_at')` |
| `url` | `get_json_object(raw_payload, '$.url')` |
| `request_url` | `get_json_object(raw_payload, '$.request_url')` |
| `request_id` | `get_json_object(raw_payload, '$.request_id')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `attempt` | `get_json_object(raw_payload, '$.attempt')` |
| `body_text` | `get_json_object(raw_payload, '$.body_text')` |
| `body_base64` | `get_json_object(raw_payload, '$.body_base64')` |
| `error` | `get_json_object(raw_payload, '$.error')` |
| `capture_mode` | `get_json_object(raw_payload, '$.capture_mode')` |
| `original_capture` | `get_json_object(raw_payload, '$.original_capture')` |
| `barcode` | `coalesce(get_json_object(raw_payload, '$.original_capture.barcode'),get_json_object(raw_payload, '$.original_capture.final_response.product.code'),get_json_object(raw_payload, '$.barcode'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.product.code'))` |
| `product_json` | `coalesce(get_json_object(raw_payload, '$.original_capture.final_response.product'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.product'))` |
| `product_name` | `coalesce(get_json_object(raw_payload, '$.original_capture.final_response.product.product_name'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.product.product_name'))` |
| `brand` | `coalesce(get_json_object(raw_payload, '$.original_capture.final_response.product.brands'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.product.brands'))` |
| `categories_tags` | `coalesce(get_json_object(raw_payload, '$.original_capture.final_response.product.categories_tags'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.product.categories_tags'))` |
| `api_status` | `coalesce(get_json_object(raw_payload, '$.original_capture.final_response.status'),get_json_object(get_json_object(raw_payload, '$.body_text'), '$.status'))` |
### `api_customer_membership`

| Added column | Source extraction |
|---|---|
| `http_status` | `get_json_object(raw_payload, '$.http_status')` |
| `fetched_at` | `get_json_object(raw_payload, '$.fetched_at')` |
| `url` | `get_json_object(raw_payload, '$.url')` |
| `request_url` | `get_json_object(raw_payload, '$.request_url')` |
| `request_id` | `get_json_object(raw_payload, '$.request_id')` |
| `source_system` | `get_json_object(raw_payload, '$.source_system')` |
| `source_epoch` | `get_json_object(raw_payload, '$.source_epoch')` |
| `attempt` | `get_json_object(raw_payload, '$.attempt')` |
| `body_text` | `get_json_object(raw_payload, '$.body_text')` |
| `body_base64` | `get_json_object(raw_payload, '$.body_base64')` |
| `error` | `get_json_object(raw_payload, '$.error')` |
| `capture_mode` | `get_json_object(raw_payload, '$.capture_mode')` |
| `page` | `get_json_object(get_json_object(raw_payload, '$.body_text'), '$.page')` |
| `has_more` | `get_json_object(get_json_object(raw_payload, '$.body_text'), '$.has_more')` |
| `customer_records` | `get_json_object(get_json_object(raw_payload, '$.body_text'), '$.data')` |
### `source_control_totals`

| Added column | Source extraction |
|---|---|
| `selling_location_id` | `get_json_object(raw_payload, '$.selling_location_id')` |
| `channel` | `get_json_object(raw_payload, '$.channel')` |
| `business_date` | `get_json_object(raw_payload, '$.business_date')` |
| `line_count` | `get_json_object(raw_payload, '$.line_count')` |
| `basket_count` | `get_json_object(raw_payload, '$.basket_count')` |
| `sale_net_ex_tax` | `get_json_object(raw_payload, '$.sale_net_ex_tax')` |
### `loyalty_ledger`

| Added column | Source extraction |
|---|---|
| `loyalty_entry_id` | `get_json_object(raw_payload, '$.loyalty_entry_id')` |
| `membership_id` | `get_json_object(raw_payload, '$.membership_id')` |
| `entry_type` | `get_json_object(raw_payload, '$.entry_type')` |
| `points_delta` | `get_json_object(raw_payload, '$.points_delta')` |
| `posted_at` | `get_json_object(raw_payload, '$.posted_at')` |
| `sale_id` | `get_json_object(raw_payload, '$.sale_id')` |
| `sale_line_no` | `get_json_object(raw_payload, '$.sale_line_no')` |
| `return_id` | `get_json_object(raw_payload, '$.return_id')` |
| `return_line_no` | `get_json_object(raw_payload, '$.return_line_no')` |
| `rule_version` | `get_json_object(raw_payload, '$.rule_version')` |
### `physical_counts`

| Added column | Source extraction |
|---|---|
| `count_id` | `get_json_object(raw_payload, '$.count_id')` |
| `line_no` | `get_json_object(raw_payload, '$.line_no')` |
| `count_version` | `get_json_object(raw_payload, '$.count_version')` |
| `location_id` | `get_json_object(raw_payload, '$.location_id')` |
| `product_id` | `get_json_object(raw_payload, '$.product_id')` |
| `count_ts` | `get_json_object(raw_payload, '$.count_ts')` |
| `cutoff_movement_seq` | `get_json_object(raw_payload, '$.cutoff_movement_seq')` |
| `physical_qty` | `get_json_object(raw_payload, '$.physical_qty')` |
| `observed_by` | `get_json_object(raw_payload, '$.observed_by')` |
### `return_lines`

| Added column | Source extraction |
|---|---|
| `return_id` | `get_json_object(raw_payload, '$.return_id')` |
| `line_no` | `get_json_object(raw_payload, '$.line_no')` |
| `original_sale_id` | `get_json_object(raw_payload, '$.original_sale_id')` |
| `original_sale_line_no` | `get_json_object(raw_payload, '$.original_sale_line_no')` |
| `customer_id` | `get_json_object(raw_payload, '$.customer_id')` |
| `return_location_id` | `get_json_object(raw_payload, '$.return_location_id')` |
| `return_channel` | `get_json_object(raw_payload, '$.return_channel')` |
| `return_ts` | `get_json_object(raw_payload, '$.return_ts')` |
| `business_date` | `get_json_object(raw_payload, '$.business_date')` |
| `reason_code` | `get_json_object(raw_payload, '$.reason_code')` |
| `status` | `get_json_object(raw_payload, '$.status')` |
| `quantity` | `get_json_object(raw_payload, '$.quantity')` |
| `refund_ex_tax` | `get_json_object(raw_payload, '$.refund_ex_tax')` |
| `tax_refund` | `get_json_object(raw_payload, '$.tax_refund')` |
| `refund_total` | `get_json_object(raw_payload, '$.refund_total')` |
| `disposition` | `get_json_object(raw_payload, '$.disposition')` |
| `points_reversed` | `get_json_object(raw_payload, '$.points_reversed')` |

### Loyalty API customer rows

`retail_dev.bronze.api_customer_membership` retains one row per original HTTP page, its original `_ingest_id`, API status/body fields, `page`, `has_more` and `customer_records`. `retail_dev.bronze.api_customer_membership_rows` is a view that exposes customer/membership fields directly: `customer_id`, `full_name`, `email`, `registered_at`, `is_active`, `updated_at`, `membership_id`, `enrolled_at`, `tier`, `tier_effective_at`, `points_balance`. It keeps the parent page fields, raw payload and metadata, and adds `_child_index` and unique `_row_ingest_id`. It does not create a separate physical master table or change the original page grain.

Migration uses the existing API job in maintenance mode; it adds columns and backfills existing rows, with before/after SHA-256 fingerprints over every original raw/metadata value. No source replay or checkpoint reset occurs. The original ADLS landing/reference files remain unchanged. Future file/stream writes populate the same columns before their existing idempotent merges. Local Delta tables use the equivalent additive projection and a one-time preserved-row backfill.

Examples are in `queries/databricks_bronze.sql`. Query sales with `WHERE sale_id='...'`, CDC with `WHERE product_id='...' AND operation='4'`, and customer membership with `WHERE customer_id='...'` on the rows view. Numeric Bronze columns remain raw text; use `try_cast` for exploration or the typed Silver columns for analytics.
