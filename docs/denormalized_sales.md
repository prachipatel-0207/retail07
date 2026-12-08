# Denormalized sales source contract (v2)

New STORE and ONLINE purchases emit one record per sale/product line. A two-product basket
has two records sharing sale_id; line_no identifies each line. Basket-level values repeat.
IDs remain useful identifiers: their presence does not make a record normalized.

The earlier v1 contract flattened headers and lines but required separate lookups for names
and other descriptive attributes. V2 embeds these source objects under source_context:

| Embedded object | Included attributes |
|---|---|
| product | ID, SKU, barcode, name, brand, category, unit, price, cost, currency, active/update metadata |
| selling_location | ID, code, name, type, region, timezone, opening/closing and update metadata |
| fulfillment_location | Same location attributes; initially STORE for offline, WAREHOUSE for online |
| customer | ID, synthetic name/email, registration and update metadata; null for anonymous sales |
| membership | Membership/customer IDs, tier, points balance, enrollment/effective/update metadata; null for nonmembers |
| promotion | ID/version, name/type, percentage, eligibility, dates, limits and status; null without a promotion |

These are embedded JSON objects, so the record is nested and denormalized. It does not
require a join to identify a product/store/customer description. Repetition across sales
lines is intentional. Top-level sales quantities and financial amounts remain authoritative
for the transaction; embedded product list price and promotion details are source context.

SQL operational masters and transactions remain normalized. During a new purchase the
simulator stores the full v2 payload in deployment.sale_line_snapshot in the same transaction
as sales, inventory movements and loyalty postings. Its PK/FK is (sale_id,line_no), referencing
dbo.sale_line. For ONLINE the same payload is also placed in dbo.event_outbox. STORE exports
read the frozen payload, validate it against commercial source rows, and do not join current
descriptions into old receipts. SKU and descriptions survive subsequent master edits.

origin=TRANSACTION_SNAPSHOT and captured_at denote the simulated sale timestamp. Membership
tier and points_balance describe source state before this basket's earns/tier refresh;
points_earned on each sale line describes the new points. Synthetic time must advance in
order when simulating realistic membership history.

Business.setup creates the helper snapshot table idempotently for existing or fresh local
source databases. Existing v1 transactions/outbox rows and immutable deliveries remain v1;
they are not retrospectively assigned supposed historical descriptions. Consumers accept
both schema versions. New purchases always produce v2. Silver will branch by schema_version
and resolve missing v1 attributes explicitly during its later implementation.

Bronze preserves supplied payloads and ingestion metadata. Denormalization happens in the
sales source generator, not through Bronze joins. Native inventory CDC keeps the real
source change images; API responses retain their original response shape. Raw does not
require every source type to have the same denormalized schema.

## Inspect the generated local examples

- generated/denormalized-v2/sample-store-sale.pretty.json
- generated/denormalized-v2/sample-online-sale.pretty.json
- generated/denormalized-v2/store-batch/store_sale_lines.ndjson (two lines, one basket)
- generated/denormalized-v2/online-v2-preview/online_sale_events.ndjson (two lines, one basket)
- generated/denormalized-v2/report.json

The pretty JSON files are inspection copies. NDJSON remains the actual delivery format.
All-pending-preview also includes old v1 events; online-v2-preview selects the new demo
basket only. Previewing does not send events or acknowledge the SQL outbox.

Run from the project root with the local SQL instance available:

```powershell
.\.venv\Scripts\python.exe scripts/checks/verify_denormalized_sales.py
```

The first run creates two bounded demo purchases (four sale lines) in RetailPS07 and local
raw Delta tables. Fixed request IDs prevent repeated stock deduction on rerun. It verifies
contracts, persistent SQL snapshots, exact raw payload preservation and zero-insert replay.
It makes no Azure calls. Run the existing CDC poll afterward to spool these new inventory
movements; generating these sales does not itself advance the extractor cursor.
