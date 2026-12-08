Update, 2 December 2026: the combined job is replaced by four independent source jobs. See [independent_jobs.md](independent_jobs.md) for guarded recurrence, source-specific commands and existing checkpoint reuse. Earlier job IDs below are historical.

# Databricks Bronze on the existing protected trial

Update, 30 November 2026: [reference_files.md](reference_files.md) describes the active
simplified design. Eight reference tables were retired after file-backup verification;
only ten raw source/control tables remain. The 18-table counts below are historical.

Workspace: `ps07retail`, East US. Catalog/schema: `retail_dev.bronze`.
The subscription must remain the existing enabled Free Trial with spending limit On.
Never upgrade, remove the limit, change payment settings, or buy Marketplace products.
Every root `databricks.ps1` command verifies this through Azure Resource Manager first.

## Storage and identity

The existing `databricks-connector` managed identity and storage credential are reused.
Three project external locations govern the existing storage account:

| Unity Catalog location | ADLS path |
|---|---|
| retail_landing_dev | landing container, retail/dev |
| retail_lakehouse_dev | lakehouse container, retail/dev |
| retail_checkpoints_dev | checkpoints container, retail/dev |

All containers belong to `stretaildev6e0a1435`. The `retail_dev` catalog has managed
storage in the lakehouse location. Bronze tables are managed Delta tables: Databricks
controls their metadata/file layout, while the Delta files are stored in Azure ADLS.
Landing source files and streaming checkpoints are separate from the table storage.
The user's existing `demo_container` location is unchanged and is not our landing path.

`retail_eventhubs_dev` is a separate Unity Catalog SERVICE credential using the same
connector identity. Its Azure Event Hubs receiver role is scoped to `pos-dev`. This
does not enable shared keys or store connection strings, tokens or client secrets.

## Compute and deployment

The workspace only permits serverless compute. A classic single-node definition was
rejected before compute started; the deployed bundle uses serverless Environment 4
with the project wheel dependency instead. Standard performance, no schedule, one
concurrent job run, zero task retries and a 1,800-second overall timeout bound each run.
Serverless controls node allocation; the Azure 4-vCPU VM quota does not define its size.
Predictive optimization is disabled for the project catalog to avoid background
maintenance. Compute consumes existing trial credit; these are not always-free jobs.

Python and SQL code remain in VS Code. The wheel is deployed through the existing
bundle. There are no project notebooks. Development bundle files live under the
signed-in user's workspace directory to satisfy Databricks development isolation.

## Commands

Open PowerShell in `C:\Projects\retail-platform` after Azure CLI sign-in.

```powershell
# One-time/idempotent metadata configuration. This starts no compute.
.\databricks.ps1 configure

# Validate/build/upload the wheel and create/update the job. Starts no compute.
.\databricks.ps1 deploy

# Start ONLY API -> batch -> CDC tasks, finite AvailableNow ingestion.
.\databricks.ps1 files
.\databricks.ps1 status

# After the file-source run succeeds, optionally publish more pending SQL events.
.\cloud.ps1 publish -Limit 8

# Start ONLY direct Event Hubs/Kafka ingestion with the managed identity.
.\databricks.ps1 stream
.\databricks.ps1 status

# Download the actual Spark audit reports; no SQL warehouse is started.
.\databricks.ps1 reports
# Inspect completed task diagnostics when needed.
.\databricks.ps1 logs

# Optional verification only: rerun all four sources from their existing checkpoints.
# This starts another credit-funded run. Do not publish/upload new data while comparing counts.
.\databricks.ps1 replay
```

`files` and `stream` return after submission. Check status until TERMINATED/SUCCESS
before submitting another phase. There is no recurring Databricks schedule and no
always-on stream. Repeating these commands is an explicit new compute run and uses
credit, even if no new data is present. The stream processes the offsets available
when its AvailableNow run starts, commits its checkpoint, and then stops.
The deployment wrapper rejects a second submission while a project run is active.

The local source runner remains separate: `run.ps1 start` creates purchases, collects
API observations and polls native SQL CDC. `cloud.ps1 sync` uploads its completed file
deliveries. `cloud.ps1 publish` sends validated online SQL outbox events directly to
Event Hubs; its SQL acknowledgment never decrements inventory again. The earlier
local `cloud.ps1 capture/ingest` path remains available for verification but is not
required for the direct Event Hubs -> Databricks path.

## Source and layer behavior

- API: raw saved Open Food Facts responses and raw loyalty REST observations.
- Batch: daily offline sales and control totals; opening reference seed and optional
  SQL reference/support snapshots are separate deliveries, not additional sales.
- CDC: raw opening snapshots plus native inventory balance/movement changes, including
  before/after images. No SQL inventory is reconstructed or updated in Bronze.
- Stream: raw Event Hubs Kafka messages with topic, partition and Kafka offset.
  Shared-key auth stays disabled. Kafka authentication uses the UC service credential.

File ingestion uses Auto Loader binary files, preserving each source line and routing
it to a registered raw table. Unknown file routes fail the batch. Insert-only Delta
merges preserve delivered duplicates at different positions while suppressing a
repeat of the same file/line or Kafka offset. Malformed JSON and invalid UTF-8 stream
bytes are retained with parse status for downstream quarantine decisions.

Checkpoints are independent per source under
`checkpoints/retail/dev/retail_dev/bronze_<source>`. API/batch/CDC checkpoints are
different from the local verification receipts. Do not delete them to force replay.
Event Hubs has 24-hour retention; failOnDataLoss is enabled. The historical ADLS
stream archive is retained but is not silently treated as Kafka offsets or reloaded
as fresh broker deliveries. A controlled historical backfill is a separate operation.

After CDC and streaming runs, Spark verifies raw table counts and duplicate ingest
identities, records native CDC operation codes, and writes audit JSON to the
checkpoints container under `retail/dev/retail_dev/reports/`. The root reports command
copies those small files into `data/state/databricks/`. A job's successful audit is
Bronze verification, not Silver business-quality validation.

Silver/SCD dimensions, facts, quarantine/reprocessing and Gold KPI views remain a
subsequent Databricks implementation milestone. The existing local Silver tables
are not automatically uploaded or relabeled as Databricks tables.

## Initial native execution verified, 27 November 2026

Job ID: `456551588772838`. File-source run `539816403239841` succeeded for all three
selected tasks. Direct streaming run `1086541554884265` succeeded using the managed
identity. These are native Databricks Spark results, not the older local Delta report.

| Source | Raw rows |
|---|---:|
| API | 1,002: 1,000 saved product responses and 2 loyalty HTTP observations |
| Batch | 18,866: opening references plus 5 offline sales and 3 control records |
| CDC | 16,053: opening snapshots plus native changes, including operations 2/3/4 |
| Direct Event Hubs stream | 8 newly published existing SQL outbox events |

All 18 raw tables were created; 15 contain rows. The remaining tables (returns,
physical counts and loyalty ledger) are empty in this bounded initial cloud load.
Each initial phase reported zero duplicate ingestion IDs. These counts cover the
deliveries uploaded for this milestone; remaining local source deliveries/outbox
backlogs are not implicitly marked synchronized. Later uploads and publish calls
will be picked up by subsequent explicit runs.

Initial audit copies are kept under `data/state/databricks/`. A separate all-source
replay/SQL verification is recorded in `verification.json` after its checks finish.

Final acceptance passed: replay run `525182213156681` completed all four tasks
successfully using wheel 0.1.1. Every table's row count matched the saved first-run
snapshot. Duplicate ingestion IDs remained zero. All eight sampled native Kafka
event IDs matched acknowledged SQL outbox records and had valid raw JSON. All 8,004
SQL stock rows matched their pre-transport checksum. The subscription was checked
again after verification: Enabled, FreeTrial_2014-09-01, spendingLimit On. No billing
settings were changed. All 101 local automated tests, lint and PowerShell syntax
checks passed; bundle deployment built the wheel successfully.
The acceptance script compares this frozen initial dataset. Loading more source
deliveries legitimately changes its baseline counts and requires a new acceptance
snapshot; the reports command remains usable for ongoing inspection.

View the tables under Catalog -> retail_dev -> bronze. To inspect counts without
starting a SQL warehouse, run `databricks.ps1 reports`. Queries for an explicitly
started Databricks SQL session are in `queries/databricks_bronze.sql`; SQL warehouse
execution would also consume trial credit and was not needed for this acceptance.

References:

- https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/authentication
- https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-services/service-credentials

## Queryable business columns

The four feeds now share a versioned raw-text extraction registry (`src/retail/bronze_columns.py`). Each existing Bronze table keeps `raw_payload` and every original ingestion column, and adds its own business columns. Sales expose IDs, quantities, money fields and denormalized source context; inventory CDC exposes source keys, quantities, image operation and LSNs; API exposes request/response and product/page fields; related transactional batch tables expose their source fields. Failed casts are not hidden: Bronze preserves source text and Silver owns strict types/quality validation.

The one-time `databricks.ps1 migrate-columns` action runs maintenance on the existing API job, adds/backfills columns, fingerprints every original raw/metadata value and creates the API membership rows view. It does not generate purchases, upload source data, reset checkpoints or recreate tables. Automatic source starts are blocked until rollout verification is complete. The migration submission reserves one slot from the shared daily limit and requires another slot for Silver. Repeating the same migration version returns its existing run ID.

The follow-up Silver operation `verify-columns` reads the expanded columns and checks projection consistency against raw data before normal validation. It refuses to publish if any business table hash changes from the previous publication; only quarantine retry metadata and DQ metrics may differ. This protects the existing facts, dimensions, inventory and SCD history during a schema-only rollout.

Full columns and JSON mappings: `docs/bronze_table_dictionary.md`. Direct comparison examples: `queries/databricks_bronze.sql`. The logical view `bronze.api_customer_membership_rows` exposes customer/membership fields from page arrays with `_child_index` and `_row_ingest_id`, while preserving the original page table and its grain. No physical master tables are added to Bronze.

### Verified rollout, 3 December 2026

Migration run 740818527142102 and Silver validation run 296878319672937 both succeeded. All ten physical Bronze table row counts and every original raw/ingestion field were preserved. The 370 original ADLS landing/reference files and the SQL inventory quantity/sequence fingerprint are unchanged. All 19 Silver business-table hashes match their previous publication; 214 accepted sales remain. The API customer-row view matches all 4,000 customer records across retained page captures. All 149 local tests passed. Evidence: `data/state/bronze-columns-verification.json` and `data/state/bronze-columns-local-validation.json`.

No new source generation, source upload, checkpoint reset or services were needed. The two remaining daily starts were used for maintenance and Silver validation; the shared cap is now 12/12 for 3 December (India time). The trial was reverified Enabled, spending limit On, with no billing changes. No rerun is required to query the backfilled columns. Normal ingestion will populate them automatically on future sessions when the daily budget allows.
