**Current source architecture (11 December 2026):** [Python/file generation with inventory-only SQL and genuine CDC](docs/INVENTORY_ONLY_SOURCE.md). DEV and QA retain their existing isolated identities and checkpoints.

**Current environments and CI/CD:** [DEV/QA/PROD configuration, QA acceptance and guarded GitHub delivery](docs/ENVIRONMENTS_AND_CICD.md).

**Full automation:** [generation, upload, Bronze and automatic Silver](docs/full_automation.md), started with `flow.ps1 start`.

**Update, 2 December 2026:** [Independent Bronze jobs, guarded frequency execution and Silver storage reuse](docs/independent_jobs.md).

# PS-07 Retail

Current architecture: [docs/reference_files.md](docs/reference_files.md).
Master/reference data stays in versioned ADLS files and feeds Silver directly.
Databricks Bronze contains ten raw transaction/API/CDC/control tables; no separate
product/customer/store/promotion/policy/supplier/seed tables remain there.

Start with **START_HERE.md**. Run **run.ps1 start** for the automatic local workflow;
use status, inspect, query and stop from another terminal. See docs/local_scheduler.md.

For the protected **$200 Azure trial only**, use **cloud.ps1** and
**docs/trial_cloud.md**. ADLS and Event Hubs are provisioned. All four sources can
land in ADLS; cloud-sourced Bronze is processed into a separate local Delta dataset
under data/cloud-dev/. Never upgrade this subscription or remove its spending limit.

Native Databricks Bronze is now loaded and replay-verified in `retail_dev.bronze`
inside the existing `ps07retail` serverless workspace. Native Silver is deployed in
`retail_dev.silver` with typed Delta storage, SCD, quality checks and persistent
quarantine. See [docs/databricks_silver.md](docs/databricks_silver.md) and
[the full table dictionary](docs/silver_table_dictionary.md). Use **databricks.ps1** and
**docs/databricks_bronze.md** for that path; `cloud.ps1 ingest` remains the separate
local verification path. All native jobs are finite and unscheduled.

    run.ps1                     One command entry point
    cloud.ps1                   Bounded protected-trial upload/stream/ingest commands
    data/
      source/                   File-owned retail state, request journal and migration archive
      reference/                Seed and saved product API responses
      landing/
        api/                    Product and loyalty responses
        batch/                  Offline sales and related source exports
        stream/                 Durable local queue and earlier manual previews
        cdc/                    Native SQL inventory snapshot and change files
      preview/                  Readable examples and a file list per run
      bronze/                   One set of actual local raw Delta tables
      silver/                   Atomic typed conformed publications
      state/                    Run identities, CDC cursor and ingest receipts
      cloud-dev/                Isolated ADLS downloads, Delta Bronze and cloud receipts
    queries/                    Ready-to-run local SQL examples
    conf/                       Configuration
    src/retail/                 Python implementation and packaged schemas
    source_sql/                 Operational SQL schema and native CDC setup
    tests/                      Automated checks
    scripts/advanced/           Individual source/cloud commands
    scripts/checks/             Acceptance and recovery checks
    docs/                       Detailed design documentation

The default DEV operational source is localhost / RetailPS07Simple, using Windows authentication.
QA uses RetailPS07QA and explicit -Environment qa commands.
New sales lines carry frozen, denormalized source context. Bronze preserves raw
payloads. Silver dimensions/facts, CDC state/history and audited quarantine are now
implemented locally and in Databricks. Gold KPI views are implemented in Databricks; see docs/gold.md and docs/local_silver.md.

Default API mode replays saved Open Food Facts responses and calls the local loyalty
HTTP API. Generate with -LiveApi for a new public product response. Inventory CDC is
genuine SQL Server native CDC. The continuous stream uses a durable local queue from the file-backed online outbox;
the run.ps1 local runner does not send to Event Hubs. Use cloud.ps1 publish/capture
for the genuine Azure stream. Earlier manual previews remain transport fixtures.

Historical outputs remain in generated/. VS Code hides that folder, the virtual
environment, caches and build artifacts by default. The current flow uses data/.
The prior shared-source data tree is archived separately; its cursor is retained as
historical evidence. The active workflow uses a fresh CDC cursor.

Azure artifacts remain in databricks.yml and resources/. Four ingestion tasks and
DEV/QA/PROD targets are defined. DEV and QA use the existing ps07retail workspace
with separate catalogs, ADLS prefixes, SQL source databases, stream topics and
checkpoints. PROD remains configuration only and is blocked pending a separately
approved rollout. See docs/ENVIRONMENTS_AND_CICD.md for native ingestion and delivery.
The earlier local cloud bridge remains available for separate verification.

The default DEV source identity is retail-simple-v1; QA uses retail-qa-v1. The previous shared-source data tree
is preserved under archive/pre-isolation-20261123-v1/data/. Its database, RetailPS07,
is retained unchanged. Data-folder identity and delivery-epoch checks reject accidental
mixing with this clean workflow. Only opening reference data and cached product
responses were reused; no earlier sales, current stock or CDC cursor was imported.

Automatic schedule settings are in conf/scheduler.local.json. The test profile uses a
10x simulated calendar and short real delays to test daily boundaries without waiting
a day. Check data/state/runtime/verification.json for the four-source acceptance result.

After ingestion, run run.ps1 silver, quality and the Silver SQL examples (queries/06-09).
Silver is currently a manual local correctness build from pinned Bronze versions; it
does not change SQL inventory or Bronze. It publishes typed Delta tables atomically.

## DEV, QA and PROD

Environment boundaries, QA commands and CI/CD are documented in [ENVIRONMENTS_AND_CICD.md](docs/ENVIRONMENTS_AND_CICD.md). All cloud commands stay on the existing protected Free Trial.

PROD setup and approved QA-to-PROD delivery: [PROD_ROLLOUT.md](docs/PROD_ROLLOUT.md).
