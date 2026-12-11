# Databricks Silver: run and understand the flow

Update, 2 December 2026: [independent_jobs.md](independent_jobs.md) describes four separate Bronze jobs and content-reusing Silver storage. The old per-run full-copy retention has been replaced.

From `C:\Projects\retail-platform`, after the desired source deliveries are in Bronze:

```powershell
.\databricks.ps1 silver
.\databricks.ps1 status
.\databricks.ps1 logs
.\databricks.ps1 reports
```

Run `silver` once, then use `status` until it finishes; repeating `silver` does not monitor a running job. The controller refuses concurrent runs of this Silver job. `reports` downloads the latest published report into `data/state/databricks/report-silver.json`. Local `run.ps1 silver` still builds local Delta, not cloud tables. A Silver build does not generate, upload, or ingest new source data.

## Where the data flows

```mermaid
flowchart LR
 SQL[Local SQL operational retailer] --> BATCH[Daily offline export]
 SQL --> OUTBOX[Online outbox]
 SQL --> CDC[Native SQL inventory CDC]
 API[Product and loyalty API captures] --> ADLS[Immutable ADLS transaction files]
 BATCH --> ADLS
 CDC --> ADLS
 OUTBOX --> EH[Event Hubs]
 ADLS --> BRONZE[10 raw Bronze tables]
 EH --> BRONZE
 MASTERS[Versioned ADLS master files] --> GATE[Shared Silver quality and SCD rules]
 BRONZE --> GATE
 GATE --> STORAGE[Typed Delta Silver partitions]
 GATE --> Q[Persistent quarantine and audited corrections]
 Q --> GATE
 STORAGE --> VIEWS[Current Silver dimension and fact views]
```

Master NDJSON files stay under `landing/retail/dev/reference/ready/<manifest SHA256>/`. Silver checks the manifest, file hashes and source epoch. It pins each Bronze Delta version and records the reference manifest versions. These are individually pinned inputs, not a cross-table transactional source snapshot: an incomplete basket, late parent or missing CDC image waits at the quality gate.

There are four source mechanisms: API, batch, stream and CDC. ADLS reference files are supporting batch snapshots, not a fifth source. API observations remain in Bronze; redundant master copies do not.

Python validates the full purchase and persists a recoverable file request. SQL atomically applies its inventory movements and idempotency receipt; file recovery then publishes the frozen purchase/outbox/loyalty state. Deliberately bad test payloads do not create a second operational purchase. Source ownership and interrupted-commit recovery are described in [INVENTORY_ONLY_SOURCE.md](INVENTORY_ONLY_SOURCE.md). Silver checks are an additional analytical gate and do not retroactively undo a committed SQL transaction. Offline STORE stock and online WAREHOUSE stock use separate location/product keys. Daily export only delivers offline sales; stock already changed when the purchase occurred. SQL native CDC captures those changes. Silver reconstructs stock from CDC and movements; accepting a sales fact never subtracts stock a second time.

## What appears in Unity Catalog

- `retail_dev.bronze`: ten original raw transaction/API/CDC/control Delta tables.
- `retail_dev.silver_storage`: 21 typed managed Delta tables, partitioned by `_publication_id`. These contain the actual Silver data in the existing lakehouse ADLS managed storage.
- `retail_dev.silver`: 21 current-publication views named `dim_product`, `fact_sales`, etc. Query these for ordinary analysis. They project the exact documented business columns from the corresponding physical Delta table.
- `retail_dev.silver_control.current`: one active-publication pointer.
- `retail_dev.silver_control.publication_tables`: per-table storage identity, normalized content hash and row count for each logical publication.
- `retail_dev.silver_control.publication_runs`: append-only build/validation/publication/failure audit events.
- `retail_dev.silver_control.correction_log`: append-only audited correction requests accepted by validation.

Changed tables are staged and verified; unchanged table data is reused. A complete mapping is published through the single pointer, then obsolete live storage rows are pruned. SCD business history remains inside dimensions. Query the current views after job completion. The per-table storage ID is found through publication_tables and can differ from the global publication ID. Old full snapshots are no longer retained as live rows; Delta time travel/removal retention still applies. This is an application publication protocol, not a cross-table database transaction. See independent_jobs.md for migration, cleanup and concurrency limits.

PKs/SKs/FKs are application-validated logical constraints, not SQL Server-style enforced Delta foreign keys. Decimal money/cost types and UTC/date types are explicit, including for empty tables. Full lineage, columns and keys: [silver_table_dictionary.md](silver_table_dictionary.md). Master files do not need redundant Bronze tables.

## Dimensions and SCD

Product/store/customer use SCD2 source-effective history with half-open `[effective_from_utc,effective_to_utc)` intervals, `is_current`, and `attribute_hash`. Product category/brand/unit/status, store region/type/status/open/close, and customer membership/tier/status changes produce history. Descriptions such as names are Type 1 corrections. Points do not create a customer version on every purchase. Promotion rules use explicit source rule versions; facts reference the applicable version. Surrogate keys are stable epoch-scoped hashes, with zero members for anonymous customers and no promotion; duplicate/null PKs abort publication.

Accepted denormalized sale snapshots also supply source-effective retailer dimension observations. External Open Food Facts observations go into `product_catalog`; they do not invent retailer SKUs or prices. Facts resolve effective dimension versions at business event time. Late valid history is resolved again on replay.

## Quality and quarantine

The shared model checks JSON/contracts, source epoch/channel/location, quantities, timestamp policy, monetary equations, basket completeness, batch controls, effective references, promotion eligibility and loyalty rules. Business events are deduplicated by key/revision. Conflicting values at the same revision are quarantined. Inventory checks CDC identity, ordered LSN/sequence, before/after pairs, deletes and complete movement prefixes. Returns check original purchases and cumulative quantities/refunds. Missing source data is not fabricated.

Quarantine preserves the original payload, candidate payload, source provenance, rule/reason, first-seen/attempt/resolution times, status and correction ID. Statuses are `PENDING`, `REPROCESSED` and `REJECTED`. Every successful build persists the state in its Delta publication. Reprocessing increases the attempt counter without appending duplicate facts:

```powershell
.\databricks.ps1 reprocess
.\databricks.ps1 status
.\databricks.ps1 reports
```

Newly arrived parent records, complete baskets or CDC pairs can resolve automatically after their normal ingestion. Remaining invalid records stay pending; the configured seven-day unresolved SLA makes them rejected. Rejected records require an explicit new audited correction to reopen. Reprocess reads current cloud inputs again; it does not silently ingest a source backlog or reset offsets.

For a verified correction, copy the full `candidate_payload` into a JSON file, fix it from trusted evidence, and submit:

```powershell
.\databricks.ps1 correct -QuarantineId 'ACTUAL_ID' -CorrectionFile 'data/corrections/verified.json' -Reason 'Verified against source evidence'
```

This uploads an immutable request to the existing checkpoints container. The job checks the epoch, record identity, CDC operation and observed API HTTP status, journals the correction, and reapplies all normal rules. It changes neither SQL nor Bronze. A failed/invented API result is not repaired with a made-up product name. Invalid correction requests fail before model publication; accepted requests remain in the journal if the later build fails, so a rerun can recover them.

## Inspect with SQL

[queries/10_databricks_silver.sql](../queries/10_databricks_silver.sql) contains cloud queries. These are for an already available query surface; do not create or start additional compute just to inspect them. Catalog Explorer previews and completed job reports are sufficient for initial checks.

No physical counts means shrinkage is NULL/unobserved; it is not assumed zero. Empty source returns/count/loyalty deliveries produce typed empty outputs. API points are last-known observations, distinct from the source posting ledger. Gold views are implemented separately; this operation builds Silver.

## Trial and execution limits

The controller verifies the exact configured subscription is Enabled, `FreeTrial_2014-09-01`, with spending limit On before cloud commands. DEV and QA are deployed with isolated catalogs and source/checkpoint paths. This adds a finite Standard serverless job to the existing workspace: 1,800-second timeout, no retries and no schedule. It uses existing ADLS containers and managed-identity permissions. No payment method, offer, spending-limit, billing or paid-upgrade change is performed.

Running jobs and storage consume trial credits; these services are not intrinsically free. Actual remaining credits are not inferred from the original $200 allowance. Leave the Azure spending limit enabled. The job stops on failure/timeout; it does not authorize an upgrade. Existing Event Hubs capacity can consume credits while idle.

For this bounded learning dataset, the model collects verified inputs and computes the existing Python rules inside Databricks, then writes native typed Delta with Spark. This is a correctness-first full rebuild, not a distributed million-row benchmark. Input limits and job timeout bound the demonstration; scalable incremental Spark transforms are future optimization. Per-table version pinning and dependency quarantine handle delivery skew, rather than claiming a single source-wide snapshot.

## Acceptance commands

After a successful run:

```powershell
.\.venv\Scripts\python.exe scripts/checks/verify_databricks_silver.py
```

For an unchanged-input replay, first save the current report as a baseline (for example `data/state/databricks/silver-replay-before.json`), run `databricks.ps1 reprocess`, wait for success, then:

```powershell
.\.venv\Scripts\python.exe scripts/checks/verify_databricks_silver.py --baseline data/state/databricks/silver-replay-before.json
```

The verifier reads metadata/reports without starting compute. It checks all 21 physical tables and views, exact columns/types, view publication definitions, pinned input equality, all 18 business-output hashes/counts, and persisted quarantine retry evidence. The other three outputs are quarantine state, corrections and quality metrics; their attempt/time metrics may legitimately change. Local tests cover late SCD/parent recovery, corrections, expiry, and failed-publication recovery.
## PS-07 analytical readiness

The brief names fact_sales, fact_inventory, fact_returns and shared store/product/customer/promotion/date dimensions. They are all present; dim_channel and the supporting CDC/membership/quality outputs make the lineage explicit. Gold remains a separate next step.

| Future Gold metric | Silver inputs / safeguards |
|---|---|
| Same-store sales growth | fact_sales net amounts, fact_returns, dim_store opening/closing/status history and dim_date comparable periods; select physical STORE locations and do not count warehouses as stores |
| Sell-through rate | fact_sales quantities/returns plus opening stock and receipt movements from inventory_movements; do not use sum of daily closing balances as stock supplied |
| Shrinkage % | inventory_counts book_qty/physical_qty/variance_qty at cutoff_movement_seq, with fact_inventory values; no observed count means NULL/unavailable |
| Basket size | fact_sales sale_id/line_no/quantity after complete-basket and deduplication rules; distinct products/lines and total units are separately available |
| Promotion effectiveness | fact_sales discount/net values and promotion_sk, dim_promotion source rule versions and promotion_eligibility; returns retain the original promotion |
| Loyalty analysis | fact_sales/fact_returns earned/reversed points, source loyalty_ledger postings, dim_customer membership/tier history and customer_membership last-known balances |

Source delivery coverage and enough comparable history are required before interpreting these metrics. The current bounded cloud slice is for pipeline correctness, not representative retail performance.

## Latest cloud acceptance checkpoint

The corrected cloud publication contains 667 products, 12 locations, 1,001 customer dimension members (including anonymous), four promotion members (including no promotion), 500 memberships, 12 accepted sale lines (five offline and seven online), 8,004 current stock keys and 8,004 daily inventory facts. There are 8,032 accepted balance images and 8,015 stock movements. Returns/counts/loyalty posting outputs are empty because the current cloud source slice has no such deliveries. These are native Databricks outputs, not local Delta counts.

Reprocessing recovered 15 previously quarantined sale/control records after the runtime source identity was corrected. The original first publication is retained for audit. Of 355 quarantine identities, 15 are REPROCESSED and 340 remain PENDING: 332 missing-name product responses, one failed HTTP observation, one incomplete online basket line and six stock states awaiting movement history. No data correction was fabricated. The final unchanged-input replay evidence is written to `data/state/databricks/silver-verification.json` by the acceptance command.

Final acceptance, 30 November 2026: native run `237228954250751` succeeded on wheel 0.3.2. All 18 business-table hashes/counts were unchanged on replay; all 355 quarantine identities persisted and were retried (maximum attempts 2), with their first-seen timestamps preserved. Exact columns/types and publication-view definitions matched all 21 outputs. Read-only hashes of all 28 SQL business/support tables were unchanged. All 113 local tests and lint/format checks passed.
