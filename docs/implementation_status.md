# Current PROD delivery - 16 December 2026

PROD is deployed with independent SQL inventory/CDC, file sources, ADLS prefixes, Event Hub, catalog and five jobs. QA and PROD accepted the same immutable 0.10.0 wheel: ten source checks and twelve Gold checks passed in each environment. PROD has five sale lines, twenty-four stock balances, twenty-nine inventory movements and fourteen Gold views. All 183 unit tests and Windows CI passed. The bounded rollout used twelve cloud starts. Final isolation and FreeTrial / spending-limit-On checks passed; no billing settings changed. See [PROD_ROLLOUT.md](PROD_ROLLOUT.md) for locations and receipts.

The dated sections below describe historical delivery checkpoints.

---

# Historical inventory-only source delivery - 11 December 2026

DEV (`RetailPS07Simple`) and QA (`RetailPS07QA`) now retain only the two inventory business tables plus four inventory/CDC support tables. Nineteen retail tables and four obsolete support tables per database were archived and retired with inventory hashes preserved. Python JSON files own master data, denormalized sales, loyalty and the online outbox. SQL-managed CDC objects and the historical `RetailPS07` database remain.

Both local four-source acceptance suites passed after retirement, including native update-before/update-after CDC, retry safety and concurrent source scheduling. All 176 unit tests and GitHub CI passed. The detailed architecture, retained table list, source paths, recovery protocol and entry points are in [INVENTORY_ONLY_SOURCE.md](INVENTORY_ONLY_SOURCE.md).

Native DEV and QA acceptance passed all ten checks per environment: four Bronze jobs and Silver succeeded, both test baskets reached Bronze/Silver/CDC, and current Silver stock matched SQL. Native CDC included operations 2, 3 and 4. QA accepted sale lines increased from 10 to 66, including retained valid local test history. The tested 0.9.1 release is deployed to both environments. Eleven cloud starts were used in total, including one DEV verification rerun after fixing a sampled-report limitation. Gold logic was unchanged and was not rerun. See the source guide for test IDs and evidence paths. Final archive/table/source/publication isolation checks passed; evidence is `data/state/source-refactor/final-audit.json`. Existing trial protection, shared daily start budget and DEV/QA separation remain in force. Billing and subscription settings were not changed; PROD was not deployed.

---

# Historical environment delivery — 8 December 2026

DEV and QA now use separate local SQL databases, source epochs, catalogs, ADLS prefixes, stream topics and all source/ingestion/publication checkpoints. PROD has isolated configuration and a GitHub approval environment; provisioning and execution remain blocked pending a separately approved rollout.

The repository is published at https://github.com/prachipatel-0207/retail07. Hosted CI runs 167 offline tests, lint, formatting, package and reference checks. Manual CD uses a registered local Windows runner, an immutable SHA-256-verified wheel and the owner's QA approval gate. It starts no Azure resources on a code push. No payment, subscription offer, spending-limit or SKU/capacity settings were changed.

QA's four native Bronze jobs and Silver succeeded. Ten source checks passed, including both purchases across Bronze/Silver/CDC and SQL-to-Silver inventory reconciliation. QA contains ten accepted sale lines, twenty-four current stock balances, forty-four inventory history rows and no quarantined records in this valid-data test. Native CDC includes operations 2, 3 and 4. The first local test generated data before a bootstrap-folder issue was corrected; its valid transactions were retained and ingested, not discarded.

A later network interruption abandoned the original local deployment job after native Silver had completed. Recovery reuses the exact original release and sealed test cohort; it does not regenerate purchases or repeat successful Bronze/Silver jobs. The source also retries read-only transient DNS failures. Gold validation succeeded with fourteen logical views and all twelve checks passing. The complete acceptance used six cloud starts. Its report and release receipt are under the QA state directory.

DEV's inventory checksum, Silver publication and all 370 original ADLS raw-file metadata fingerprints remained unchanged. Evidence: `data/state/environment-isolation-verification.json`. QA source verification and query examples: `data/environments/qa/state/all-sources-test-verification.json` and `data/environments/qa/preview/cloud-test.sql`.

Current guide: [ENVIRONMENTS_AND_CICD.md](ENVIRONMENTS_AND_CICD.md). The dated sections below are historical checkpoints and do not describe the current rollout.

---

# Implementation update - 2 December 2026

Four independent Bronze jobs are deployed (API, batch, CDC, stream); their previous checkpoint paths are preserved. The guarded local coordinator in `databricks.ps1 watch` enforces input eligibility, source intervals, session limits and trial protection. No unattended Azure schedules or continuous jobs are enabled. One serialized Silver job is retained.

Native Silver now reuses unchanged physical table partitions through `silver_control.publication_tables`, writes changed outputs only, and prunes obsolete live rows after promotion. The migration removed 176,291 redundant live rows and preserved all 18 business outputs. Normal Delta recovery retention still applies to removed files. There are four Silver control tables, including the new publication-to-storage mapping.

The test suite has 123 passing tests. Current guide: [independent_jobs.md](independent_jobs.md). The active SQL database still has 28 required operational/support tables; no unused extra source tables were found, and no source table was dropped.

The earlier 30 November status below describes the previous full-copy publication checkpoint.

# Implementation status - 30 November 2026

## Active flow

The active project is `C:\Projects\retail-platform`, SQL database `RetailPS07Simple`, source epoch `retail-simple-v1`. Historical `RetailPS07` and old exports remain separate. Source generators and application SQL run locally; native Bronze and Silver run in the existing Azure Databricks `ps07retail` workspace. No project notebooks are required.

API captures, daily offline exports, online Event Hubs messages and native SQL inventory CDC feed ten transactional Bronze tables. Versioned master files remain in ADLS and feed Silver directly. Eight redundant master/seed Bronze tables were retired after source-file verification; raw files were retained.

## Implemented

- Source simulation: transactional sales, stock, movement, promotions, loyalty, returns, replenishment/receipts, independent physical-count state and a durable online outbox.
- Local automatic runner: random online/offline purchases, daily closed-day export, API capture, native CDC extraction and local raw Delta ingestion.
- Azure storage and Event Hubs publication with managed identity/Entra authentication and dataset isolation.
- Native Databricks Bronze: API/batch/CDC file ingestion and live Kafka ingestion, finite jobs, metadata and replay evidence.
- Silver: conformed dimensions, SCD2 history/Type1 descriptions, sale/return/daily inventory facts, current/historical CDC stock and movements, policies/counts/membership/catalog outputs.
- Shared quality gate: contracts, money/baskets/controls, effective references, promotions/loyalty, CDC images/order/movement reconciliation, return constraints and PK/FK checks.
- Persistent Delta quarantine, status/attempt history, explicit expiry/reopen rules and append-only audited corrections.
- Native Silver publication: 21 typed managed Delta tables, 21 current-publication views and three publication/correction control tables. Job timeout 1,800 seconds, Standard performance, serial, no schedule or automatic retries.
- Read-only table dictionaries, SQL dependency review, native acceptance tooling, 113 passing local tests and lint/format checks.

## What the Azure result means

Cloud Bronze currently contains a bounded slice of the operational source. Do not compare its sales or loyalty counts directly to all SQL rows and claim full reconciliation. Missing basket lines, late sales parents or incomplete movement prefixes are dependency failures for quarantine/reprocessing, not permission to invent data or reset source offsets. Empty return/count/ledger source deliveries correctly produce typed empty Silver outputs.

Current DEV native results and replay evidence are in `data/state/databricks/report-silver.json` and `silver-verification.json` when the acceptance command finishes. See [databricks_silver.md](databricks_silver.md), [silver_table_dictionary.md](silver_table_dictionary.md) and [sql_server_roles.md](sql_server_roles.md). Earlier local acceptance counts in `local_silver.md` describe the fuller local dataset, not the bounded cloud slice.

## Boundaries and next work

Silver uses bounded full rebuilds with pinned Delta versions and verified reference manifests; transformation rules run in Python in Databricks and Spark writes typed native Delta. Distributed million-row/incremental performance and production SLAs are unmeasured. Gold KPI views/reporting are a later stage; physical Gold marts are excluded. CI definitions exist locally; no remote repository publishing or automated Azure CD claim is made. Only DEV resources are deployed, while logical UAT/PROD bundle targets remain configuration.

The exact existing subscription must remain Enabled Free Trial with spending limit On. No billing, offer, payment, spending-limit or paid-upgrade change is authorized or performed. Running serverless jobs, storage and existing idle Event Hubs capacity consume trial credits. Do not imply these services are always free or that the original $200 balance is still intact.

## Historical native Silver verification checkpoint

Final run `237228954250751` succeeded on 30 November 2026. Replay preserved all 18 business outputs and quarantine audit timestamps, and all 28 source SQL table content hashes stayed unchanged. Current accepted sales: 12 lines; current inventory: 8,004 stock keys; quarantine: 15 recovered and 340 pending with explicit reasons. `data/state/databricks/silver-verification.json` contains the saved evidence.
