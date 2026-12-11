# Full-flow automation - generation through Silver

Current source architecture: [inventory-only SQL and Python file sources](INVENTORY_ONLY_SOURCE.md). SQL Server holds inventory and CDC support; Python files hold sales, master data, loyalty and the event outbox. DEV and QA use separate roots and databases.

From `C:\Projects\retail-platform`, one command starts the complete bounded demo:

```powershell
.\flow.ps1 start -DurationSeconds 3600 -MaxStarts 8
```

Keep this terminal open. In another terminal:

```powershell
.\flow.ps1 status
.\databricks.ps1 jobs
.\flow.ps1 stop
```

This command owns the local source runner and cloud coordinator. Do not start `run.ps1 start` or `databricks.ps1 watch` separately at the same time. It does not install an unattended background service or modify Azure billing.

## Automatic sequence

1. Check the exact existing subscription is Enabled Free Trial with spending limit On, verify source/cloud epoch and the five deployed jobs, and check the shared automatic-start budget.
2. Verify local SQL Server Agent is running. If the saved CDC cursor has expired, preserve its old state/files, take a consistent new inventory/movement snapshot, record the retention gap and install the new cursor only after the snapshot succeeds.
3. Start the existing source simulator: online purchases at random 5-20 second intervals, offline purchases at 30-90 seconds, loyalty API every five minutes, daily cached product captures, closed-day batch export after 00:05 India time, and CDC polling every five seconds.
4. Automatically upload committed API/batch/CDC/reference deliveries in passes of up to eight. While a full pass leaves backlog, retry after one second; otherwise check every 30 seconds. Stop is checked between deliveries. Automatically publish pending file-outbox events every five seconds (up to 100 per pass). These are target polling intervals; network and transaction time can delay a pass.
5. Monitor committed ADLS manifests and Event Hubs positions and submit each independent Bronze job only when its input fingerprint changes and its cadence allows it. API/CDC minimum spacing is five minutes; batch follows new daily/revision delivery with a one-minute minimum; stream checks use a one-minute minimum.
6. Persist the exact inputs required by the cohort. Run Silver only after every required source fingerprint has been acknowledged by a successful run of its deployed Bronze job. Failed, missing, canceled or unfinished Bronze runs block Silver. Reserve enough starts for the required Bronze jobs plus Silver before opening a cohort. New ingestion submissions wait during this Silver publication. Source generation and upload can continue; later input becomes the next cohort. Silver has a five-minute minimum spacing, with startup/job duration adding latency.
7. Stop generators at the requested duration or when the budget reaches its reserved Silver slot. Finish the source runner's normal drain, upload remaining deliveries, and monitor submitted jobs up to the drain deadline.

Short acceptance sessions of 60 seconds or less finish generation and transport first, then run the cloud cohort. This gives a repeatable test with up to four Bronze starts and one Silver start. Normal longer sessions begin ingestion after a one-minute warm-up.

## Bounds and honest completion states

`DurationSeconds` is the maximum generation window, not the total wall-clock runtime. `DrainSeconds` defaults to 3,600 and permits already-submitted finite jobs to finish afterward. The coordinator can stop generation early to preserve a Silver budget slot. Defaults allow eight cloud starts per session. Valid values are generation 10-7,200 seconds, 5-12 cloud starts, and drain 300-7,200 seconds.

The persisted 12-automatic-starts-per-India-day limit is shared with the older Bronze-only watcher and now includes Silver starts too. A new session requires at least five remaining automatic starts before it generates data. Manual CLI/UI runs are not counted by this local ledger. Run-count limits are not a dollar-cost estimate; the Azure Free Trial spending limit remains the payment protection.

- `COMPLETE`: generation stopped, local transport backlog is empty, known cloud input fingerprints were acknowledged by successful Bronze runs, and Silver published the resulting cohort.
- `BUDGET_PAUSED_WITH_BACKLOG`: the run cap prevents more work; remaining source files/events/inputs stay durable for another session. This is not a claim that every generated record reached Silver.
- `DRAIN_TIMEOUT_WITH_BACKLOG`: submitted work did not finish within the drain window; inspect job states and resume later.
- `STOPPED`: user stopped generation and further submissions. Existing finite cloud runs may finish.
- `FAILED`: a prerequisite or repeated operational error stopped the controller; read the error and saved job IDs.

Successful source fingerprints are acknowledged only after job success. Databricks submission tokens are written before the POST, and retries use the same token, avoiding duplicate runs after lost responses. Unknown submissions, pending run IDs, budgets and input acknowledgements survive a restart. Acknowledgements include the deployed job ID; old acknowledgements from a different job cannot skip a new source job. The submission journal `data/state/databricks/submissions.jsonl` distinguishes automatic submissions from direct CLI submissions. A direct Silver CLI command is blocked while this full-flow coordinator holds its lock. Stop requests do not retry an unknown submission. Sources and Silver retain their existing separate checkpoints and table publication guards.

Status includes a phase (`GENERATING`, `UPLOADING`, `BRONZE_RUNNING`, `SILVER_RUNNING` or `WAITING_FOR_CADENCE`). The authoritative local controller report is `data/state/full-flow.json`; its log for a redirected run is whatever output path you choose. The common durable job ledger is `data/state/databricks/source-scheduler.json`. Source files remain in the existing `data/landing` structure; no new parallel project dataset is created.

## Local service prerequisite

The SQL engine and SQL Server Agent must be running. SQL Agent performs genuine transaction-log capture. On this machine the default-instance service is `SQLSERVERAGENT`.

If Windows denies service control, open **PowerShell as Administrator** and run:

```powershell
Start-Service -Name SQLSERVERAGENT
```

The controller cannot grant itself Windows administrator rights. It checks the service before generating purchases or submitting cloud jobs. It does not restart SQL Server, silently skip CDC, or substitute simulated changes for native CDC.

## Retention-gap recovery

An expired CDC cursor cannot recover before/after images SQL Server already cleaned up. Recovery records that fact explicitly in `data/state/cdc-recovery/<id>/audit.json`. It archives the old cursor, retains old source files, and takes a quiesced snapshot of current inventory plus the full immutable movement ledger. The new snapshot lives under `data/landing/cdc/recovery/<id>/` and is automatically included in upload/ingestion. It preserves the existing database and source epoch; it does not reset stock, delete sales or replace the project dataset.

Silver processes retained older images as well as the new snapshot, preserving known before/after history. The complete movement prefix validates current stock. Missing expired images are never fabricated. Previous raw Bronze and correction records remain auditable. A later recovery snapshot is a genuine new source observation, unlike the obsolete per-run storage copies removed in the earlier storage migration.

## Daily batch and live inventory

Current-day offline purchases change stock immediately in SQL and flow through CDC. Their offline sales facts wait for the closed-day batch after 00:05 on the following day; this is intentional. Related loyalty/return records may wait in quarantine for those sale parents. Online events can arrive sooner through Event Hubs. The simulator uses synthetic transactions and local loyalty REST; cached product captures are explicitly labelled, and no paid external API subscription is introduced.

## Free Trial restriction

Every cloud transport command and every job submission rechecks the configured protected Free Trial. No offer, payment, SKU, spending-limit, Marketplace, or billing upgrade is performed. No new Azure service is provisioned. Existing Databricks, storage and Event Hubs consume remaining trial credits; the original $200 is not a statement of the current balance. The workflow deliberately uses finite jobs and bounded sessions rather than promising free 24/7 operation.

## Verified on 3 December 2026

The bounded 30-second-generation acceptance run finished `COMPLETE`, with generation stopped, zero transport backlog and exactly five automatic cloud starts. Native Databricks timestamps confirm API, batch, CDC and stream Bronze all succeeded before Silver started. Silver also succeeded. The detailed local evidence is `data/state/full-flow-verification.json`; its run IDs are linked to the five existing jobs. All 137 local tests passed.

Bronze audit found zero duplicate ingest IDs and zero online parsing errors, and genuine CDC operations 2/3/4. Silver published 194 accepted sales lines, 8,004 inventory keys and 8,222 unique inventory movements. Its normal quarantine/reprocessing rules remain active; successful automation does not mean every business record passes quality checks.

The source comparison found all 70 closed-day offline lines and all 50 current-day online lines in Bronze. Fifteen current-day store lines correctly wait for the next daily batch. Eight older online events, originally published on 26 November before the current ingestion flow, are absent from Bronze; the Event Hub has short retention. These are a separately audited historical gap, not lost generation from this acceptance session. Their exact original SQL outbox payloads are backed up in `data/state/online-historical-missing.json`. They have not been republished, and no extra compute runs were started for historical recovery. Preserve their original IDs if replaying them; do not create new sales or deduct inventory again.

The local restart fix also clears a previous session's saved budget-block flag and recomputes the current budget. Already-reserved in-flight jobs do not consume another reservation or falsely block the next session.

## Daytime test of all four sources

A normal `flow.ps1 start -DurationSeconds 30` does not export today's newly generated store purchases. It can ingest an older closed-day batch or catch up overdue exports. To test fresh data from every source during the day, use the explicit one-shot test:

```powershell
.\flow.ps1 test -MaxStarts 5
.\flow.ps1 verify
```

`test` immediately creates one ONLINE basket and one STORE basket through the existing transactional SQL business logic, captures local loyalty REST and reuses the saved product API responses, exports a full current-day STORE snapshot with control totals, captures real inventory CDC through SQL Agent, uploads files/publishes online events, and waits for four Bronze jobs then Silver. It does not wait for midnight or alter the normal scheduler. There is no interval generation window in this one-shot mode. Cloud startup and processing can still take several minutes.

The daytime batch is explicitly `TEST_INTRADAY_SNAPSHOT`, with `business_day_closed=false` in its manifest. It lives under `data/landing/batch/scheduled/<date>/rtest-<test-id>/`. It does not advance the normal daily batch revision/checkpoint. A later daily export may contain the same sale IDs; Silver's normal business-key/revision deduplication prevents counting them twice. Native Bronze retains raw deliveries as received. Test purchases are synthetic but committed operational sales in this same project dataset, not imaginary inventory changes applied in Databricks.

The usual Free Trial guard and shared 12-start daily cap apply. A fresh all-source test requires five available starts and is bounded to five with the command above. Run `verify` after the controller says COMPLETE; it reads existing reports and local SQL without submitting another Databricks job.

## Checking new table data

`flow.ps1 verify` writes `data/state/all-sources-test-verification.json`. It reports before/after Bronze counts, the exact test sale IDs/line counts in Bronze and Silver, the corresponding CDC movements, and compares changed Silver inventory quantities/sequences with current SQL inventory. It also lists the committed ADLS paths. The Silver job's own report includes the pinned input Delta versions, recent source records and recent accepted sales/inventory.

Open `data/preview/cloud-test.sql` in VS Code after verification. Its WHERE clauses already contain the last test's actual sale IDs and inventory keys. Run those queries in an existing Databricks query surface to inspect batch and streaming raw rows, CDC movement records, the latest API capture, typed Silver sales, current inventory and relevant quarantine records. Query execution needs compute and consumes trial credits; the report-based `verify` command avoids another Spark job.

A row count alone is insufficient for mutable tables: `silver.inventory_current` can stay at 8,004 keys while on-hand quantities and movement sequences change. A cached product response may be reused with no new product rows; the fresh loyalty API capture proves new API ingestion. Silver facts can be fewer than raw sale lines because quality failures remain in quarantine. The test report checks the particular valid test baskets, not just overall growth.

## Finding files in ADLS

In the existing Azure storage account `stretaildev6e0a1435`, browse these containers and prefixes:

| Container | Prefix | Contents |
|---|---|---|
| landing | `retail/dev/api/ready/<manifest-sha>/` | Product/loyalty raw NDJSON and manifest |
| landing | `retail/dev/batch/ready/<manifest-sha>/` | Offline sales/control totals and related transactional files |
| landing | `retail/dev/cdc/ready/<manifest-sha>/` | Inventory snapshots/changes and manifests |
| landing | `retail/dev/reference/ready/<manifest-sha>/` | Master files used directly by Silver |
| lakehouse | `retail/dev/__unitystorage/catalogs/.../tables/.../` | Unity Catalog managed Delta data/logs for Bronze and Silver storage |
| checkpoints | `retail/dev/retail_dev/bronze_api`, `bronze_batch`, `bronze_cdc`, `bronze_stream` | Separate ingestion progress |
| checkpoints | `retail/dev/retail_dev/reports/silver.json` | Current Silver result, pinned input versions and recent records |

Online events travel through the existing Event Hub `eh-retail-dev-6e0a1435 / pos-dev`; they are not uploaded as batch files into `landing`. Once ingested, their raw table is `retail_dev.bronze.online_sale_events`, whose Delta files live in `lakehouse`. Bronze `_file_path` identifies file-based deliveries; `_topic`, `_partition` and `_offset` identify streaming records. The generated verification SQL includes `DESCRIBE DETAIL` to show a physical table's exact managed storage location. Use catalog tables/views to query data; do not edit Unity Catalog managed files manually.

### Daytime acceptance result, 3 December 2026

Test `c523ba51b2ab468f80beebbe89fda569` finished COMPLETE; `flow.ps1 verify` returned PASS for every check. Exactly five cloud starts were used. All 141 local tests passed.

| Data | Before | After |
|---|---:|---:|
| Bronze loyalty API response pages | 6 | 8 |
| Bronze offline sale lines | 70 | 88 |
| Bronze online sale events | 125 | 127 |
| Bronze inventory balance CDC images | 16,444 | 16,454 |
| Bronze inventory movement CDC rows | 16,379 | 16,384 |
| Silver accepted sale lines | 194 | 214 |

The offline snapshot has 15 previously waiting current-day lines plus three new test lines. Two new online lines also arrived. Verification found both exact test baskets in Bronze and Silver, all five corresponding inventory movement events, and matching SQL/Silver quantity and sequence values for all five affected inventory keys. Ten balance images are the five update-before (3) and five update-after (4) images. Product API raw rows stayed at 1,000 because this test reused the explicitly cached responses.

The completed source run IDs were API 283888859057482, batch 358208713574543, CDC 983774621891521 and stream 572108931450802; automatic Silver was 586356849756497. No further generation or cloud runs remain active. The protected Free Trial was rechecked as Enabled, spending limit On.

The two acceptance sessions used 10 of the controller's 12 automatic starts for 3 December (India time). Only two automatic starts remain that day, so another five-start all-source test will be blocked before generation. `flow.ps1 verify` and reading the saved report do not consume job-start slots. The guard must not be reset to force extra runs.
