# Four sources on the protected Azure trial

Update, 27 November 2026: the existing `ps07retail` workspace is available while
the subscription remains Free Trial with limit On. Native serverless Bronze jobs
are now deployed; see [databricks_bronze.md](databricks_bronze.md). This document
describes the earlier local processing bridge, which remains separate and usable.

The user's fixed requirement is: use only the original $200 trial credit within
its validity period. Never upgrade to pay-as-you-go, remove the spending limit,
or buy separately billed services. If a service requires those changes, stop that
part of the deployment. Do not replace the hard spending limit with a budget alert.

`cloud.ps1` verifies the configured subscription through Azure Resource Manager
before every network command. It refuses a disabled subscription, a different
offer, or a spending limit other than On. It has no billing-change operations.
This checks the trial protection; it does not report the remaining credit balance.

## Current architecture

| Source | Operational origin | Cloud path |
|---|---|---|
| API | Saved Open Food Facts responses and local loyalty REST observations | Verified delivery -> ADLS landing/api/ready |
| Batch | SQL offline purchases, closed-day exports, reference/support snapshots | Verified delivery -> ADLS landing/batch/ready |
| Streaming | SQL online-sales outbox | Event Hubs -> local Python consumer -> ADLS landing/stream/ready |
| CDC | Native SQL inventory change tables, bootstrap and captured changes | Verified delivery -> ADLS landing/cdc/ready |

SQL Server remains on your computer. Both online and offline purchases update SQL
inventory in their original business transaction. Their separate store/warehouse
stock keys are unchanged. Publishing to Event Hubs and uploading files never
decrement stock again. CDC remains native SQL CDC, not a calculation from sale files.

This verification bridge processes data locally. `cloud.ps1 ingest` downloads data FROM ADLS
and writes real local Delta Bronze under `data/cloud-dev/bronze/`. It does not create
Databricks tables or run cloud Spark. The existing local Silver implementation is
retained; a separate cloud-sourced Silver run is not part of these commands yet.

The cloud verification dataset is isolated from `data/bronze/`, local runtime
offsets, source CDC cursors, previous trial data and `archive/`. Only the active
`retail-simple-v1` dataset is accepted. The upload discovery excludes manual previews
and the scheduler's `test` API directory. Historical closed-day batches already
produced by the accelerated source simulation remain explicitly historical data.

## Resources

- ADLS: `stretaildev6e0a1435`, East US, Standard LRS.
- Containers: landing, lakehouse, checkpoints; only landing is consumed here.
- Event Hubs namespace: `eh-retail-dev-6e0a1435`, Standard, one throughput unit.
- Event hub: `pos-dev`, one partition, 24-hour delete retention.
- Consumer group: `bronze-local`.
- Namespace auto-inflate is disabled; local/shared-key authentication is disabled.
- The signed-in user has sender and receiver roles scoped to this event hub.
- `AzureCliCredential` supplies Entra authentication; no keys or secrets are stored.

Event Hubs Standard uses trial credit while the namespace exists, even when no
producer is running. Stopping Python stops generation/capture, not the namespace's
capacity charge. Keep the spending limit on. Before deleting resources at the end of
the exercise, finish capture and keep the repository/SQL/ADLS data you need; deletion
of the hub destroys its retained messages. These scripts never auto-upgrade billing.

## Run step by step

Open PowerShell in `C:\Projects\retail-platform` and sign in with `az login` if needed.
The existing `.venv` needs the source and Bronze dependencies, including
`azure-eventhub`, `azure-identity`, and `azure-storage-file-datalake`.
The source requirements also pin `websocket-client` for AMQP-over-WebSocket transport.

```powershell
# Confirm the trial guard and deployment names.
.\cloud.ps1 status

# Optional: produce new sales, collect API observations, export closed days and poll
# native CDC. Keep this running in another terminal while using cloud commands.
.\run.ps1 start
```

In a second terminal:

```powershell
# Upload at most eight previously unreceipted canonical deliveries.
.\cloud.ps1 sync -Limit 8

# Send at most eight pending REAL SQL online-sales outbox rows.
.\cloud.ps1 publish -Limit 8

# Read Event Hubs for 30 seconds; publish received raw batches to ADLS atomically.
.\cloud.ps1 capture -Seconds 30

# Download at most 20 unprocessed ready deliveries and write local Delta Bronze.
.\cloud.ps1 ingest -Limit 20
.\cloud.ps1 tables
.\cloud.ps1 query -Sql "SELECT _source_type, COUNT(*) AS rows FROM bronze.online_sale_events GROUP BY _source_type"
.\cloud.ps1 query -Sql "SELECT _partition, _offset, raw_payload FROM bronze.online_sale_events LIMIT 3"
```

Repeat sync/publish/capture/ingest to transport new data. Commands are bounded,
manual steps; no always-on cloud bridge or Windows service is installed. `sync`
reports at most Limit deliveries per call, so repeat it to drain a backlog. It
includes the opening reference seed and support snapshots as batch deliveries.
The source runner exports closed-day offline sales after 00:05 India time; a new
offline purchase does not immediately appear in a daily batch file.

Use `.\run.ps1 stop` from another terminal to stop the local source runner gracefully.
Its original commands query the original local pipeline. `cloud.ps1 tables/query`
query the separate dataset reconstructed from Azure.

## Delivery, replay and recovery

- Uploads verify SHA-256 file/manifest checksums, stage bytes, then rename the complete
  directory to ready. A local receipt is saved only after cloud publication succeeds.
  Uploads use 1 MiB chunks with two concurrent transfers so a large cached API response
  file does not become one long upload request on a slower connection.
- File ingestion verifies the cloud manifest digest and every downloaded file before
  Delta writes. It acknowledges a delivery only after all affected tables commit.
  Cloud downloads use parallel 1 MiB ranges. Zero-row CDC intervals contain an
  explicitly created empty NDJSON file, because the SDK skips empty upload_data calls.
  A crash after a partial multi-table commit is recovered by replaying insert-only
  merges; no cross-table transaction is claimed.
- Event Hubs publish marks a SQL outbox event published only after acknowledgment.
  A crash between acknowledgment and the SQL mark may resend the same event ID.
  Raw Bronze preserves distinct broker deliveries; Silver business deduplication is
  still required. Publication never changes inventory or loyalty a second time.
- The consumer stores original event bytes reversibly as base64, namespace/hub,
  partition, broker offset, sequence number and enqueue time in ADLS NDJSON envelopes.
  Malformed business JSON and invalid UTF-8 are retained, not silently discarded.
- The capture checkpoint advances only AFTER ADLS ready publication. Resume uses the
  last AMQP broker offset exclusively. Sequence gaps fail closed, including when
  downtime exceeds retention; recover missing history rather than skipping forward.
- Local Bronze `_offset` for this AMQP consumer is the Event Hubs sequence number,
  with `_batch_id=eventhubs-amqp-sequence-v1`. It is not a Kafka offset. The raw ADLS
  envelope retains the actual AMQP offset. Namespace/hub are included in `_topic`.
- Local state lives in `data/cloud-dev/state/`. Its cloud binding prevents accidental
  reuse with another namespace, storage account, source epoch or subscription.
- A cloud-writer lock prevents concurrent cloud commands from racing. The separate
  existing source runner can continue creating atomically published deliveries.

## Inspect Azure files

Azure Portal -> retail_platform -> stretaildev6e0a1435 -> Storage browser -> Blob
containers -> landing -> retail -> dev -> api/batch/cdc/stream -> ready.
Each delivery contains a manifest and NDJSON files. Source payloads remain raw and
denormalized; dimensions/facts are downstream transformations.

## Deferred deployment

The Databricks bundle now targets the existing serverless-only workspace; do not
upgrade this subscription to enable other compute. Databricks Free Edition
would be a separate optional learning environment with connectivity limitations;
it is not required for the four-source protected-trial path above. No ADF, Terraform,
Azure SQL migration, VM or paid Marketplace purchase is introduced.

## Verified acceptance, 26 November 2026

The initial bounded cloud run uploaded and ingested 11 deliveries into 15 local
Delta Bronze tables. All cloud files were downloaded and checksum-verified before
ingestion. This is a sample/backlog slice, not a full synchronization of all source
history. Current verification results:

| Source | Raw Bronze rows |
|---|---:|
| API | 1,002: 1,000 cached OFF observations and 2 loyalty HTTP observations |
| Batch | 18,866: opening reference rows, 5 sales lines and 3 control records |
| CDC | 16,053: opening snapshots and captured changes, including operations 2/3/4 |
| Stream | 8 real SQL outbox messages sent through Azure Event Hubs |

All 8,004 SQL inventory rows matched the pre-transport checksum. Each captured stream
event was acknowledged and marked published in SQL. Consumer restart captured zero
duplicate events. Repeating ingestion found zero unprocessed deliveries, and forcing
every committed delivery through Delta merges inserted zero rows. All 99 automated
tests, lint, PowerShell syntax and wheel build passed. At that 26 November checkpoint,
no Databricks processing had been deployed; billing remained Free Trial with limit On.

The first live test found two zero-row CDC deliveries affected by the SDK empty-upload
behavior. They were withdrawn from ready, repaired using their verified original
manifests, republished and replay-verified. The upload implementation now explicitly
creates empty files; a regression test models the SDK's empty-upload no-op.

Evidence: `data/state/trial-cloud-verification.json` and
`data/state/adls-empty-file-repair.json`. The acceptance script
`scripts/checks/verify_trial_cloud.py` uses the saved before-test stock checksum and
requires a stopped source runner to compare the same inventory state. The report
remains historical evidence after new purchases are generated; a later stock change
is not, by itself, a transport regression.

Official references:

- https://learn.microsoft.com/en-us/azure/cost-management-billing/manage/spending-limit
- https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers
- https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-trial
