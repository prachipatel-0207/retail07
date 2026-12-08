Full-flow update: [full_automation.md](full_automation.md) now connects generation, transport, Bronze and automatic Silver in one bounded controller. The Bronze-only watcher described below remains available separately.

# Independent source jobs and Silver storage reuse - 2 December 2026

Four standalone Databricks jobs replace the combined Bronze job. Each has one task, no dependency on another source, its own existing checkpoint, one concurrent run, no queued backlog/retries, Standard serverless performance and a 900-second timeout. The single Silver job remains serialized, with queued backlog disabled and its existing 1,800-second timeout. Repeated Run clicks cannot queue many full Silver builds.

## Start individual jobs

From `C:\Projects\retail-platform`:

```powershell
.\databricks.ps1 api
.\databricks.ps1 batch
.\databricks.ps1 cdc
.\databricks.ps1 stream
.\databricks.ps1 jobs
```

These are separate finite submissions; do not run all four when only one source has changed. `files` remains a convenience to submit API/batch/CDC; `replay` submits all four. `status` shows the last submitted run; `jobs` shows the latest state of all five jobs.

## Recurring ingestion without unattended trial consumption

```powershell
.\databricks.ps1 watch -DurationSeconds 3600 -MaxStarts 4
```

This is a **local coordinator**; keep its terminal open. There are no unattended Azure cron/continuous triggers. The coordinator checks the existing subscription before it starts and again for every submission, requiring Enabled Free Trial and spending limit On. It stops after the requested duration (maximum two hours), permits four starts by default, and persists a 12-automatic-starts-per-India-day cap across restarts. These are run-count controls, not a monetary balance calculation. Submitted jobs may finish after the coordinator stops; their own timeouts remain active.

| Job | Eligibility while the coordinator is running and budgets remain |
|---|---|
| bronze_api | New committed ADLS API delivery; at least 300 seconds between starts |
| bronze_batch | New committed daily batch/revision delivery; at least 60 seconds between starts |
| bronze_cdc | New committed CDC delivery; at least 300 seconds between starts |
| bronze_stream | New Event Hubs sequence fingerprint, nonempty hub; at least 60 seconds between starts |

The coordinator checks metadata roughly every 15 seconds; network/startup delays and run limits mean the intervals are targets, not an end-to-end latency SLA. CDC extraction locally can remain every five seconds while cloud ingestion groups those deliveries into five-minute runs. Batch export locally remains after 00:05 India time; ingestion follows actual delivery rather than assuming the file arrived on time. Product/loyalty captures retain their daily/five-minute source schedules.

Input fingerprints are acknowledged only after job SUCCESS. A failed job leaves the input eligible after its cadence delay. The first session may catch up already-existing deliveries because its own ledger has not seen them; existing Bronze checkpoints prevent duplicate ingestion. Later unchanged inputs do not start Spark. An empty Event Hub starts no streaming job. Run `jobs` to inspect submitted work.

**This coordinator does not generate sales, upload files, publish the SQL outbox, or automatically run Silver.** Those remain separate existing source/transport steps: `run.ps1 start` runs the local source simulation, `cloud.ps1 sync` uploads bounded deliveries, and `cloud.ps1 publish` sends bounded outbox events. Upload/publish must continue as needed before the monitor can see new cloud input. After the desired Bronze runs succeed, run Silver once:

```powershell
.\databricks.ps1 silver
.\databricks.ps1 status
.\databricks.ps1 reports
```

## Why one Silver job is appropriate

Bronze source mechanisms have separate arrival patterns. Silver combines them into shared dimensions, facts and stock state. A single serialized Silver publication avoids competing writers to those shared objects. It reads the latest pinned inputs available at build time; it does not require a new daily batch before processing online data. Missing dependencies wait in quarantine and can recover on reprocessing. One job can later contain multiple transformation tasks if volume warrants it; four Silver jobs split by input are not required.

## Silver no longer stores unchanged tables again

`silver_control.publication_tables` maps each logical publication/table to an immutable storage partition and records its content hash/count. Before writing a table, the job compares normalized content and count with the previous mapping:

- Unchanged table: reuse its existing partition; write no copy of its rows.
- Changed table: stage a new validated partition.
- Once all tables are ready: publish the new mapping through the existing single pointer.
- After publication: remove obsolete live rows from each physical storage table. A failure before promotion leaves the previous publication visible. Cleanup failures are reported and do not silently discard the newly published result.

`silver_storage` consequently has one active stored dataset per table after successful cleanup; identical runs do not multiply its live row count. Actual SCD2 history remains **within** the dimension dataset. Quarantine attempts/timestamps and freshness metrics really change on reprocessing, so those outputs may be rewritten; their older live partitions are pruned. Raw Bronze and the correction journal remain unchanged. Small publication mappings/audit summaries are intentionally retained.

The migration adopts the existing current publication before replacing view definitions. It compares and reuses old table data, then prunes the previous repeated publications only after successful validation/promotion. Query `retail_dev.silver` after job completion. To inspect storage identity, join `silver_control.current` to `silver_control.publication_tables`; the global publication ID need not equal a reused table's `_publication_id`.

Delta DELETE removes old rows from the active table, but removed Parquet files remain for ordinary Delta time travel until safe retention/VACUUM permits removal. No `VACUUM 0`, retention bypass or immediate permanent file deletion is performed. This distinction matters when checking raw ADLS byte usage. The old guarantee of indefinitely queryable full publication snapshots is replaced by content reuse plus normal Delta retention. This is an application publication protocol, not a database-wide multi-table ACID transaction; run analysis after a Silver job completes, and pin actual Delta versions for audited exports concurrent with a build.

## SQL cleanup review

The active `RetailPS07Simple` database still has 21 operational business tables and seven support tables, with 38 foreign keys. No unused additional tables were found. Product/location/customer/promotion tables still validate purchases and satisfy source FKs; sales/outbox drive streaming; returns/receipts/policies/counts/loyalty support implemented scenarios. ADLS holds analytical deliveries and does not replace those operational transactions. No active source table was dropped. Silver dim/fact copies are not created in SQL. See [sql_server_roles.md](sql_server_roles.md).

## Trial restriction

Only the exact existing protected Free Trial subscription/workspace/storage/Event Hub are used. No offer, payment, billing, spending-limit, SKU or Marketplace upgrade is performed. Compute/storage/Event Hubs consume the existing credits; the original $200 is not a statement of the current remaining balance. No coordinator is installed as an unattended background service. Stop the local terminal to stop further automatic submissions.

## Verified checkpoint - 2 December 2026

All 123 local tests passed. The actual deployed Bronze definitions were checked: one correctly routed task each, no inter-source dependencies, preserved checkpoints, finite timeouts and disabled queues. Their recurrence coordinator was tested for input detection, empty streams, failed-input retry eligibility, active-run protection, trial gating, session limits and the persisted daily cap.

Native storage migration run `956851395182526` succeeded and removed 176,291 obsolete live rows. Replay `1013499844364311` succeeded: all 18 business hashes/counts and actual Delta transaction-log versions stayed unchanged. Nineteen tables were reused; only quarantine state and quality metrics were written. All 355 quarantine identities persisted and first-seen timestamps stayed unchanged. Current values remain 667 product rows, 12 sales lines and 8,004 inventory keys. SQL content hashes for all 28 business/support tables were unchanged. Evidence: `data/state/databricks/storage-reuse-verification.json`.
