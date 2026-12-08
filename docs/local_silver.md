# Local Silver layer

Update, 30 November 2026: master/reference observations are read from versioned raw
files, not separate Bronze Delta tables. See [reference_files.md](reference_files.md).
All 18 existing Silver business outputs were verified unchanged after this switch.

The local command runs without Azure. Native execution is also available; see [databricks_silver.md](databricks_silver.md). It reads actual Bronze Delta tables,
applies the quality gate and publishes typed conformed Delta tables. It does not read
SQL Server during transformation or modify source sales, stock, loyalty, or Bronze.
The source-to-Bronze runner remains separate; Silver currently runs on command.

## Commands

From C:\Projects\retail-platform:

```powershell
.\run.ps1 silver
.\run.ps1 quality
.\run.ps1 query -File queries/06_silver_sales.sql
.\run.ps1 query -File queries/07_quality.sql
.\run.ps1 query -File queries/08_silver_inventory.sql
.\run.ps1 query -File queries/09_inventory_history.sql
```

Source start/stop and scheduled Bronze ingestion continue to use run.ps1 start/stop.
Build Silver again after new Bronze data arrives. Its separate writer lock allows
Bronze ingestion to continue while Silver reads pinned per-table Delta versions.
Cross-table dependencies arriving in separate commits wait at the quality gate and
are reconsidered on the next Silver build.

## Tables, grains and keys

| Logical table | Grain / primary key |
|---|---|
| silver.dim_product | Product SCD version; product_sk |
| silver.dim_store | STORE or WAREHOUSE SCD version; store_sk |
| silver.dim_customer | Customer/loyalty-state SCD version; customer_sk |
| silver.dim_promotion | Explicit promotion rule version; promotion_sk |
| silver.dim_date | India calendar date; date_sk YYYYMMDD |
| silver.dim_channel | STORE=1, ONLINE=2 |
| silver.fact_sales | One accepted sale_id + line_no, latest revision; sale_line_sk |
| silver.fact_returns | One return_id + line_no, latest revision; return_line_sk |
| silver.fact_inventory | Location/product/daily closing cutoff; inventory_snapshot_sk |
| silver.inventory_current | Location/product, latest accepted ordered CDC state |
| silver.inventory_history | Accepted source CDC image; source_record_id |
| silver.inventory_movements | Immutable movement_id with signed units and source sequence |
| silver.inventory_policies | Latest validated policy per location/product |
| silver.inventory_counts | Latest count version per count_id/line_no |
| silver.loyalty_ledger | Immutable source loyalty_entry_id |
| silver.promotion_eligibility | promotion_sk + product_id |
| silver.product_catalog | Latest valid external catalog observation per barcode |
| silver.customer_membership | Last-known membership/points observation per membership_id |
| quarantine.records | One rejected logical record/provenance position; quarantine_id |
| quarantine.corrections | Audited manual correction; correction_id |
| silver.dq_metrics | Processing, deduplication, quarantine and row-age metrics |

Facts reference conformed dimension surrogate keys. Sales have separate selling_store_sk
and fulfillment_store_sk. Warehouses remain in dim_store; future same-store views must
filter physical STORE locations. Returns reference their original sale line and promotion
version, with a separate return location/channel. Natural keys and source revision/identity
remain available for audit. PK/FK checks run before publication; Delta does not enforce
these relational FKs automatically.

Surrogate keys use deterministic positive 63-bit hashes scoped to the source epoch.
Collisions/duplicate PKs abort publication. Anonymous customer and no-promotion are
explicit zero-key members; supplied unknown IDs never silently become anonymous.
Money/cost are stored as DECIMAL(18,2)/(18,4), timestamps as UTC and dates as DATE.

## SCD rules

- Product: SCD2 brand/category/unit/status; names/SKU/barcode are Type 1 descriptions.
- Store: SCD2 region/type/status/open/close dates; names/code/timezone are Type 1.
- Customer: SCD2 enrollment, membership ID, tier and active status; name/email are Type 1.
  Points balance is an observed measure, not a new SCD version on each purchase.
- Promotion: explicit source rule versions are immutable business rules. A changed rule
  requires a new rule_version; name corrections may be Type 1 within a rule version.

Dimensions use source effective/update timestamps and half-open [from,to) intervals.
Late changes rebuild ordered history and re-resolve fact FKs without adding another
business fact. Conflicting values at one effective time are quarantined; unknown history
is not guessed. Fully validated v2 sales snapshots can supply source-effective dimension
observations when a standalone master delivery is late. V1 events require actual master
history. External Open Food Facts catalog data stages separately and does not invent
retailer SKU/pricing/activity or overwrite the retailer's authoritative dimensions.

## Quality gate

Validation includes source epoch, JSON/schema/required fields, monetary equations,
quantity/domain limits, source/channel/location consistency, event ID, complete baskets,
daily control totals, effective-time references, promotion eligibility/rule amounts and
membership points. Duplicate source deliveries are collapsed by business key/revision.
Conflicting financial values at one revision are quarantined instead of choosing a winner.

Inventory uses native CDC LSN/sequence order. Updates need matching before/after images;
deletes require an existing zero-stock state. Duplicate CDC identities collapse; conflicting
identities fail. Balance states must reconcile to a complete movement prefix. If a newer
state lacks its movement/pair, it waits while the last accepted state remains available.
Movement rows are append-only; changes to their immutable business values are rejected.
Sales facts never decrement inventory again.

Daily inventory closes from movements effective before the India midnight cutoff, not
from today's inventory_current. Stock is semi-additive: do not sum closing stock across
dates as if it were sales. Physical counts compare with book units at their recorded
movement cutoff. Without an observation, physical_qty/variance remain NULL, not fabricated
zero shrinkage. Returns enforce cumulative quantities, proportional refunds and points
reversal against the original sale; missing originals wait for reprocessing.

conf/silver.local.json selects simulation or real event-time mode. Real mode rejects
future sales. Simulation mode accepts the deliberately simulated business calendar.
Source row-age warnings are reported independently; idle/stopped generation can make
data old without making historical records invalid. These local row-age metrics are not
a replacement for future cloud job/transport SLA monitoring and alerts.

## Quarantine and reprocessing

Original payload, source metadata, failed rule/reason, first-seen time, attempts and
status are retained. API/customer child records preserve their full original page and
a child identifier. No guessed names, quantities, prices or IDs are used to repair data.

```powershell
.\run.ps1 query -Sql "SELECT quarantine_id, failed_rule, status FROM quarantine.records LIMIT 10"
.\run.ps1 reprocess
```

Every build/reprocess re-applies the same gate. Late references, complete baskets and
missing CDC pairs can therefore heal automatically. Valid rows are rebuilt/upserted
by the same business keys and status becomes REPROCESSED. Invalid rows remain PENDING.
After seven unresolved days, records become REJECTED and cannot re-enter automatically.

For a verified manual repair, copy the candidate_payload from its quarantine row into
a JSON file, correct it using trusted source evidence, and record a reason:

```powershell
.\run.ps1 correct -QuarantineId "ID_FROM_QUERY" -CorrectionFile "data/corrections/fixed-record.json" -Reason "Verified against source evidence"
.\run.ps1 reprocess
```

The correction is an append-only audited override; it does not edit Bronze or SQL.
Identity/CDC-operation and observed HTTP status cannot be reassigned. A new correction
also explicitly reopens a rejected record; an old expired correction cannot bypass the
rejection. A correction still must pass every normal rule. All prior attempts remain
auditable in retained publications and the correction journal.

## Publication, local limits and Azure boundary

This bounded local implementation performs a full rebuild from pinned Bronze snapshots.
It writes all typed tables into data/silver/generations/<generation>/, then atomically
switches data/state/silver-current.json only after all tables and the manifest are ready.
Queries pin one published generation, so readers do not see a half-built model. A crash
before the pointer swap leaves the prior publication available; quarantine journal
recovery follows the authoritative published snapshot. Previous generations are retained.

Reprocessing changes/replaces keyed rows; it does not append duplicate facts. Unchanged
business inputs produce unchanged business-table hashes. This is a local correctness
implementation, not a distributed million-row performance benchmark. Native Databricks execution and Unity Catalog publication now use the same model;
large-scale distributed/incremental Silver optimization remains future work. Gold KPI views are the next analytical stage; no physical Gold marts are
introduced here.

## Verification

The test suite covers late SCD resolution, Type 1 corrections, financial conflicts,
complete baskets, CDC ordering/duplicates/gaps/deletes, historical closing stock,
count variance, partial/over-returns, future dates, quarantine expiry, correction audit,
explicit reopen and a crash before publication. Source/Delta reconciliation can be run:

```powershell
.\.venv\Scripts\python.exe scripts/checks/verify_silver_local.py
```

This verifier reads SQL Server for acceptance evidence only; the Silver build itself has
no operational SQL dependency. Current-day offline sales may correctly remain absent
until their daily batch is delivered, while their stock changes are already represented
through CDC. Read data/state/silver-report.json and silver-verification.json for results.

Historical local acceptance checkpoint (the current test suite has 113 tests): 149 deduplicated sale lines, 8,004 reconciled current
stock keys and 184,092 movement-based daily stock snapshots. Four current-day offline
lines wait for their daily delivery. The 333 quarantined API observations consist of
332 missing product names and one failed HTTP observation; valid retailer dimensions
and transactions remain available. No production data correction was fabricated.
All 89 automated tests pass. Replay preserved all 18 business-table hashes and the
28 operational/control tables were unchanged across the acceptance window.
