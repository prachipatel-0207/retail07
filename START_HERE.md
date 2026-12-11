Current source ownership: [inventory-only SQL and Python/files](docs/INVENTORY_ONLY_SOURCE.md). The active SQL databases no longer store sales, customer/product masters, promotions, loyalty, returns or outbox tables.

**Gold KPIs and reporting views:** [Gold guide](docs/gold.md). Once installed, `retail_dev.gold` follows Silver automatically. Query [native views](queries/databricks_gold.sql) or use `run.ps1 query -File queries/12_gold.sql` for local Silver. No separate recurring Gold job is needed.

**Bronze business columns:** sales/CDC/API fields are now queryable directly alongside retained raw payloads and metadata. See [columns and mappings](docs/bronze_table_dictionary.md#additive-business-columns-version-1) and [comparison queries](queries/databricks_bronze.sql). Silver retains typed quality checks and validates extracted-column consistency.

**Test all four sources before midnight:** run `flow.ps1 test -MaxStarts 5`, wait for COMPLETE, then `flow.ps1 verify`. Open `data/preview/cloud-test.sql` for queries with the actual sale IDs. Normal `flow.ps1 start` keeps the 00:05 IST daily batch schedule. See [daytime test and ADLS/table checks](docs/full_automation.md#daytime-test-of-all-four-sources).

**Full automation:** [generation, upload, Bronze and automatic Silver](docs/full_automation.md), started with `flow.ps1 start`.

**Update, 2 December 2026:** [Independent Bronze jobs, guarded frequency execution and Silver storage reuse](docs/independent_jobs.md).

# Azure development setup

**Native Silver:** [docs/databricks_silver.md](docs/databricks_silver.md).
For the complete workflow, use `flow.ps1 start`: it uploads data, runs the required Bronze jobs, waits for all of them to succeed, then runs Silver automatically. Do not start a separate Silver run during that flow. For a manual workflow with no active coordinator, use `databricks.ps1 silver` after successful cloud Bronze ingestion; `databricks.ps1 reprocess` retries quarantine. All columns and table lineage: [docs/silver_table_dictionary.md](docs/silver_table_dictionary.md).
SQL table roles: [docs/sql_server_roles.md](docs/sql_server_roles.md).

**Current simplified flow:** [docs/reference_files.md](docs/reference_files.md).
Masters are versioned ADLS files read by Silver; Databricks Bronze has ten
transaction/API/CDC/control tables. The eight separate reference tables were retired.

For the existing `ps07retail` workspace, storage connections and native Databricks
Bronze jobs, use [docs/databricks_bronze.md](docs/databricks_bronze.md) and
`databricks.ps1`. The subscription's strict protected-trial guard still applies.

For the current **protected $200 trial, all four sources** workflow, use
[docs/trial_cloud.md](docs/trial_cloud.md) and `cloud.ps1`. It keeps the spending limit
on, uses ADLS + Event Hubs, and processes cloud-sourced Delta Bronze locally.
Never upgrade this subscription or remove its spending limit.

ADLS settings and the upload/inspection steps are in [docs/azure_setup.md](docs/azure_setup.md).
The existing ps07retail workspace supports native serverless jobs while the subscription
remains Free Trial with limit On. No upgrade is authorized. Local workflows below still work.

# Build and inspect Silver locally

After Bronze ingestion, run:

    .\run.ps1 silver
    .\run.ps1 quality
    .\run.ps1 query -File queries/06_silver_sales.sql
    .\run.ps1 query -File queries/07_quality.sql
    .\run.ps1 query -File queries/08_silver_inventory.sql

Silver now contains typed dimensions, sales/returns facts, CDC inventory state/history
and daily closing inventory facts. Bad records retain their payload and failure reason
in quarantine.records. Run .\run.ps1 reprocess after references or approved corrections
arrive. See docs/local_silver.md for keys, SCD rules and correction/audit commands.

Silver currently rebuilds on command; the automatic source runner below still handles
source generation and Bronze ingestion. No Azure is required. Gold KPI views and the
large-scale distributed Silver optimization remain future work. Native bounded Databricks Silver is available; see the guide above.

# Automatic local workflow

From a PowerShell terminal in C:\Projects\retail-platform:

    .\run.ps1 start

Keep that terminal open. In another terminal in the same project:

    .\run.ps1 status
    .\run.ps1 inspect
    .\run.ps1 query -File queries/05_live_online.sql
    .\run.ps1 stop

The normal schedule generates online sales every random 5-20 seconds, offline purchases
every random 30-90 seconds, exports the previous day's offline sales after 00:05 India
time, polls CDC every 5 seconds and ingests Bronze every 10 seconds. Local loyalty REST
is collected every 5 minutes; product acquisition is daily (cached by default).
These are delays after completed cycles, so processing can extend the observed interval.
The runner resumes saved work on restart. Testing leaves it stopped; it is not installed
as a Windows service or a boot-time task.

Open data/preview/live/ for readable examples. Read docs/local_scheduler.md for schedules,
checkpoints, queue behavior and the accelerated test profile. The local-only workflow uses a durable SQLite queue. The full `flow.ps1` workflow also publishes SQL outbox events to the existing Event Hub and ingests them with the native streaming Bronze job.

The command sequence below is still available as a MANUAL learning exercise. Use an
explicit -RunId with inspect to view a manual run after the live runner has been tested.

# Run the project step by step

Open C:\Projects\retail-platform in VS Code and open its PowerShell terminal.

    cd C:\Projects\retail-platform

This machine already has a seeded RetailPS07Simple SQL database and installed .venv. Keep
SQL Server and SQL Server Agent running. Azure is not needed for this local exercise.

## 1. Generate all four sources

    .\run.ps1 generate -RunId simple001 -Baskets 6

simple001 is already generated and verified. Repeating it creates no more purchases.
For NEW data, use simple002, simple003, etc. Six baskets alternate STORE and ONLINE,
with one to three products per basket. Each product line becomes one sales record.
The default time is the next simulated day after the latest source sale.

Optional explicit simulation time, later than your previous sales:

    .\run.ps1 generate -RunId practice001 -Baskets 6 -StartAt 2026-11-10T10:00:00Z

Use the original settings when repeating a RunId. Stored request identities prevent
double stock deductions when resuming after a failure. Run one workflow writer at a time.

| Source | What happens | Delivery folder |
|---|---|---|
| API | Replay saved Open Food Facts responses; start, call and close the local loyalty REST API | data/landing/api/simple001/ |
| Batch | Commit STORE purchases; export the full day's offline sales and related source snapshots | data/landing/batch/simple001/ |
| Stream | Commit ONLINE purchases; export this run's real outbox messages as a local transport fixture | data/landing/stream/simple001/ |
| CDC | Establish/reuse a consistent snapshot; wait for native inventory CDC and spool changes | data/landing/cdc/ |

To fetch a NEW public product response, use a new RunId with -LiveApi:

    .\run.ps1 generate -RunId live001 -Baskets 6 -LiveApi

conf/workflow.local.json holds the barcode. The default product mode is explicitly
CACHED_RESPONSE_REPLAY; loyalty is an actual local HTTP call in both modes.
HTTP errors are preserved as raw responses and shown in API status, not fabricated
into successful products. Native CDC requires the running SQL Agent capture job.

Operational SQL tables stay normalized. Batch/stream sales embed descriptive product,
location, customer, membership and promotion objects under source_context. Stock changes
once inside the source transaction; export and Bronze ingestion do not deduct it again.

## 2. Inspect files

    .\run.ps1 inspect -RunId simple001

Open these files in VS Code:

    data/landing/batch/simple001/sales/store_sale_lines.ndjson
    data/landing/stream/simple001/online_sale_events.ndjson
    data/landing/api/simple001/products/api_product_responses.ndjson
    data/landing/api/simple001/loyalty/api_customer_membership.ndjson
    data/landing/cdc/bootstrap/inventory_cdc_changes.ndjson
    data/landing/cdc/changes/
    data/preview/simple001/
    data/preview/simple001/files.json

NDJSON means one complete JSON record per physical line. The preview folder contains
indented JSON copies. files.json lists exact paths and counts. Every delivery includes
a manifest with counts and checksums. Generate a new run instead of editing raw files.

Related masters, physical counts and CDC bootstrap are snapshots, so their counts are
larger than the new sales count. Loyalty API records are response pages containing
multiple customers. CDC preview files distinguish balance and movement capture instances.

## 3. Load Bronze

    .\run.ps1 ingest

This loads the selected run's API, batch and stream deliveries plus all durable CDC spool
intervals into **data/bronze/**. Inspecting alone does not ingest. To select an earlier run:

    .\run.ps1 inspect -RunId simple001
    .\run.ps1 ingest -RunId simple001

Repeating ingest with identical deliveries inserts zero additional rows. A new daily
snapshot is a new raw delivery and is retained. Bronze preserves duplicate business events
at different delivery positions; Silver will handle event identities and revisions.

Stream mode assigns stable run-specific local topic/partition/offset positions. It does
not send to Event Hubs or mark the SQL outbox as published. Live streaming verification
will follow Azure setup.

## 4. List actual tables

    .\run.ps1 tables

Each data/bronze/<table>/ folder is a real Delta table with Parquet data and _delta_log.
It does not appear in SQL Server Object Explorer or a Databricks workspace. All new runs
share this one Bronze location; old generated/ test outputs are preserved separately.

## 5. Query Bronze

    .\run.ps1 query -File queries/01_counts.sql
    .\run.ps1 query -File queries/02_sales.sql
    .\run.ps1 query -File queries/03_inventory_cdc.sql
    .\run.ps1 query -File queries/04_api.sql

Or run your own SQL:

    .\run.ps1 query -Sql "SELECT COUNT(*) AS records FROM bronze.store_sale_lines"
    .\run.ps1 query -Sql "SELECT raw_payload FROM bronze.online_sale_events LIMIT 1"

The query tool reads real Delta data into an in-memory SQLite snapshot. It supports
read-only SELECT/WITH and json_extract, prints up to 200 result rows, and does not create
a persistent SQLite database. This is local inspection, not Databricks SQL. Prefer SQL
files for JSON paths to avoid PowerShell dollar-sign quoting.

Bronze stores raw_payload plus ingestion metadata. Query 02 extracts the embedded sales
descriptions directly; there are no Bronze dimension joins.

Query 03 shows native CDC images: 1=DELETE, 2=INSERT, 3=UPDATE before, 4=UPDATE after.
These raw images are history, not an already reconstructed current inventory table.

## Where things live

See README.md for the folder map. Use run.ps1, data/ and queries/ for day-to-day work.
Individual commands are grouped in scripts/advanced/, older verification scripts in
scripts/checks/. VS Code hides historical generated/ outputs and build/cache folders.
Canonical JSON schemas remain in src/retail/contracts/.

## Setup and next work

This machine is already initialized. For a fresh Python environment:

    python -m venv .venv
    .\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt -r requirements-sources.txt -r requirements-bronze.txt
    .\.venv\Scripts\python.exe -m pip install --no-build-isolation --no-deps -e .

For a fresh source database, configure SQL Server Developer and Agent, run
source_sql/apply.ps1 -Database RetailPS07Simple -EnableCdc, then scripts/advanced/load_source_seed.ps1 with
-Delivery data/reference/source-seed. See source_sql/README.md for details.
The data/ inputs are ignored by Git: a fresh checkout needs them restored or a newly
generated seed with a new source epoch. The existing source epoch must match its seed.

After you can follow generate -> inspect -> ingest -> query, configure ADLS, Event Hubs
and Databricks and verify the cloud transports. Silver is now implemented locally; Gold KPI views remain future work. Existing cloud deployment artifacts and CI are retained.

## Historical data isolation

The current source is RetailPS07Simple / retail-simple-v1. Earlier shared-source
outputs are preserved in archive/pre-isolation-20261123-v1/data/, and the RetailPS07
database is retained. The active data/ folder has a dataset identity marker and fresh
CDC cursor. Foreign source epochs are rejected during ingestion. Opening balances
were reset from the clean seed (100 units per stock key), with zero previous sales,
returns, physical counts or loyalty postings. Product reference/cache reuse is intentional.
Empty feeds will not appear as populated Delta tables until they contain records.

## Initial clean run, before automatic scheduling

simple001 completed generation, inspection, ingestion and all four SQL examples.
It contains 6 purchases / 11 product lines: 5 offline and 6 online. At that initial checkpoint, the Bronze
location had 15 populated tables and 27,918 raw records; automatic runs add further data. Return and physical-count
feeds are empty in this clean source, so they have no populated Bronze tables yet.
Replaying generation and ingestion changed no source data and inserted zero Bronze
rows. The initial 58 unit tests passed; the current suite has 89 passing tests. See data/state/workflow-verification.json for evidence.
Hashes confirmed all 27 historical SQL/control tables and 103 archived data files
remain unchanged. For your next NEW run, use simple002.

## DEV, QA and PROD

Environment boundaries, QA commands and CI/CD are documented in [ENVIRONMENTS_AND_CICD.md](docs/ENVIRONMENTS_AND_CICD.md). All cloud commands stay on the existing protected Free Trial.
