# Current SQL ownership — 11 December 2026

SQL is now inventory/CDC only in DEV and QA: two inventory business tables and four small support tables, plus SQL-managed CDC objects. Nineteen non-inventory business tables and four obsolete support tables were archived and retired after their Python/file replacements passed local source tests. Inventory hashes were unchanged during retirement. Sales, master data, loyalty, returns, replenishment and the online outbox are owned by isolated JSON file stores.

See [INVENTORY_ONLY_SOURCE.md](INVENTORY_ONLY_SOURCE.md) for current ownership, migration evidence, source paths and recovery. The review below is historical: its statement that the full retail SQL tables were required applied before the generator was refactored.

---

# SQL Server table roles and cleanup review

Rechecked 2 December 2026: the active database still contains the same 28 required business/support tables and 38 foreign keys; no unused extra tables were found. No source tables were deleted. ADLS does not replace the source simulator transaction dependencies.

Read-only review of active `RetailPS07Simple`, source epoch `retail-simple-v1`, on 30 November 2026. SQL source tables were not deleted or changed for the Silver build. Evidence: `data/state/databricks/sql-silver-review.json`.

## Why SQL remains

SQL Server is the operational retailer: it validates a generated purchase and atomically commits sale lines, stock, movements, loyalty, frozen source context and an online outbox event. ADLS is durable analytical file storage. An ADLS snapshot does not provide the existing source transaction code or its relational constraints. Replacing the source application with an ADLS-based transaction model would be a separate redesign, not a cleanup.

Master data can legitimately exist in both places: SQL is used by the operational simulator; immutable versioned ADLS files provide the lakehouse input. Removing redundant Bronze master tables did not remove the operational need for these SQL masters.

You do not need SQL copies of Bronze, Silver dimensions, Silver facts or Gold KPI views. In the active database this review found 21 dbo business tables and seven deployment/support tables, with 38 foreign-key relationships. Each still has a role:

| SQL table | Observed rows | Operational purpose / keep decision |
|---|---:|---|
| dbo.customer | 1,000 | Keep: Customer authority for purchases, returns and membership ownership. |
| dbo.event_outbox | 83 | Keep: Durable online event delivery tied to committed sale lines; retries retain event_id. |
| dbo.goods_receipt | 0 | Keep: Confirmed receipt against replenishment order; stock changes when received. |
| dbo.goods_receipt_line | 0 | Keep: Received product quantities; inventory movement references the receipt line. |
| dbo.inventory_balance | 8,004 | Keep: Current authoritative location/product stock; native CDC enabled. |
| dbo.inventory_movement | 8,157 | Keep: Append-only signed stock movement ledger; native CDC enabled; reconciles stock. |
| dbo.inventory_policy | 8,004 | Keep: Operational target stock, threshold, lead time and preferred supplier; drives restocking. |
| dbo.location | 12 | Keep: STORE and WAREHOUSE authority; controls selling and fulfillment location stock keys. |
| dbo.loyalty_ledger | 56 | Keep: Immutable EARN/REVERSAL postings supporting source points and later analytical validation. |
| dbo.loyalty_membership | 500 | Keep: Operational enrollment, tier and current points; changed atomically with eligible purchases/returns. |
| dbo.physical_count | 0 | Keep: Observed simulated physical-count results at a movement cutoff, separate from book stock. |
| dbo.product | 667 | Keep: Retailer SKU/barcode, cost/price and active product authority for sale generation/validation. |
| dbo.promotion | 3 | Keep: Operational rule versions/validity/discount conditions used to price a purchase. |
| dbo.promotion_product | 667 | Keep: Product eligibility for each operational promotion. |
| dbo.replenishment_order | 0 | Keep: Pending supplier replenishment workflow; empty until threshold is crossed. |
| dbo.replenishment_order_line | 0 | Keep: Products/quantities ordered and outstanding; avoids duplicate refill requests. |
| dbo.return_header | 0 | Keep: Return transaction ownership/date/location; required when generating valid returns. |
| dbo.return_line | 0 | Keep: Returned product line linked to original sale; cumulative return validation/refund/points. |
| dbo.sale_header | 68 | Keep: One purchase/basket; channel, customer, business timestamp and basket controls. |
| dbo.sale_line | 153 | Keep: One product line in a purchase; frozen quantities, price, discount, cost and points. |
| dbo.supplier | 1 | Keep: Supplier authority referenced by stock policy and replenishment. |
| deployment.cdc_fence | 5 | Keep: Native capture/bootstrap boundary coordination; source log watermark safety. |
| deployment.local_outbox_delivery | 83 | Keep: Separate local broker acknowledgements; keeps local delivery distinct from Azure delivery. |
| deployment.physical_state | 8,004 | Keep: Simulator hidden physical stock for controlled physical-count differences; not analytical book stock. |
| deployment.request_log | 108 | Keep: Idempotent business requests; retries cannot sell/refund/replenish twice. |
| deployment.sale_line_snapshot | 153 | Keep: Frozen denormalized sale-time context, so exports do not join later master values. |
| deployment.schema_migrations | 1 | Keep: Applied source schema version; repeatable source setup. |
| deployment.source_dataset | 1 | Keep: Active source epoch and seed identity; prevents old project data mixing. |

## CDC system tables

SQL Server transaction log records committed database changes. The SQL Agent capture job reads that log and exposes row changes through CDC change tables/functions. For inventory_balance updates, operation 3 is the before image and 4 is the after image; movement inserts use 2. Initial bootstrap rows are separate snapshots, represented as operation 0 by the project model. SQL keeps current balance plus movement history; CDC retention is not a permanent data warehouse.

Keep the native `cdc` schema, capture instances, change tables and capture/cleanup jobs under engine management. Do not manually delete CDC rows/tables. SQL cleanup retention must exceed actual extraction outages, and an expired watermark requires the documented bootstrap/reconciliation procedure. The table count above is the user business/support table review, not a promise that SQL has no engine CDC objects.

## What could eventually be retired

The older `RetailPS07` database is separate from the active `RetailPS07Simple` project. Review it independently before any explicit archival/deletion request. Local historical preview/test exports are not operational SQL tables. The local broker acknowledgement table could only be retired if the local broker path is removed from the supported application, with its code/config updated together.

Published outbox rows, old request logs and CDC fence rows may eventually have a retention policy after durable cloud delivery and required replay/return audit windows are reconciled. They are not disposable solely because data also exists in ADLS. No automatic source retention/deletion policy is introduced here. Empty return/count/receipt/replenishment tables are planned features, not abandoned tables.

## Who reads SQL and who does not

- Source generators validate and write the operational tables.
- Daily exporters, outbox publishers, reference exporters and CDC extraction read SQL and deliver immutable data to ADLS/Event Hubs.
- Databricks Bronze reads those deliveries/messages.
- Databricks Silver reads Bronze plus versioned ADLS reference files. It never reads/writes operational SQL while transforming.
- Separate acceptance scripts may read SQL to reconcile results; these are checks, not the Silver transformation input.

Native cloud Bronze currently contains a bounded slice of delivered source data, not every SQL sale/loyalty posting. Source/current-cloud counts may differ legitimately. CDC may arrive ahead of sales; delayed facts wait on their required parents rather than changing source stock again.

