# Automatic local four-source workflow

Run from C:\Projects\retail-platform. The isolated source remains RetailPS07Simple /
retail-simple-v1; all current Delta tables remain in data/bronze/.

## Start, inspect, query, stop

```powershell
.\run.ps1 start
```

Leave that terminal open. The runner runs in the foreground until Ctrl+C. In another
PowerShell terminal in the project folder:

```powershell
.\run.ps1 status
.\run.ps1 inspect
.\run.ps1 tables
.\run.ps1 query -File queries/05_live_online.sql
.\run.ps1 stop
```

Start the same command again to resume saved sequences, queued messages, file receipts
and CDC progress. Stop completes in-flight work, publishes outstanding local messages,
waits for a native CDC capture fence, and drains committed deliveries into Bronze.
It does not export the still-open current offline business day early.

No Windows service or boot-time task is installed. The computer, SQL Server and SQL
Server Agent must stay running; the foreground runner must stay open for generation
and ingestion. Restart catches up existing closed-day source sales and pending messages.
It does not fabricate purchases for time the generator was off.

## Default schedule

Settings are in conf/scheduler.local.json. Delays are measured after a successful cycle;
processing time, lock waits and retry time can extend the observed interval.

| Task | Default |
|---|---|
| Online purchases | Random 5-20 second delay |
| Offline purchases | Random 30-90 second delay during the business day |
| SQL outbox -> local durable queue | Every 2 seconds |
| Native inventory CDC extraction | Every 5 seconds |
| Local Bronze ingestion | Every 10 seconds |
| Daily offline export | Previous day, from 00:05 Asia/Kolkata; checked every 30 seconds |
| Loyalty REST collection | Every 300 seconds |
| Product API acquisition | On first start, then every 86,400 seconds; progress survives restart |
| Refill/receipt policy maintenance | Every 30 seconds; existing 10% threshold and lead time apply |

Jobs run in separate threads, with separate SQL connections. A long Delta write does
not pause purchase generation. SQL business transactions serialize stock and loyalty
changes and prevent overselling. Only one local workflow writer may own this data tree.
Read-only status, inspection and SQL queries remain available while it runs.

The product API defaults to explicitly labeled saved Open Food Facts responses. The
loyalty API is an actual local HTTP request on every scheduled collection. To request
fresh public product responses when the product task is due:

```powershell
.\run.ps1 start -LiveApi
```

HTTP error responses remain raw data with their response status. The next scheduled
acquisition retries with a new observation; failed responses are not relabeled successful.
You can edit normal interval settings while stopped and restart. An already pending
transaction retains its original request, time and selected products for safe recovery.

## Source and storage flow

Online/offline purchases commit sale header/lines, inventory balance/movements, frozen
denormalized context and eligible loyalty postings atomically in SQL. Online purchases
also append SQL outbox rows. Both channels affect inventory immediately, independently
of export timing. Neither publishing nor ingestion sells stock or awards points again.

The online publisher validates SQL outbox bodies and commits them to the durable SQLite
queue at data/landing/stream/local-broker.sqlite. Messages have stable topic, partition 0,
monotonic offsets and unique event IDs. The local SQL receipt is recorded only after the
queue commit. Retrying after a crash recovers the same event/offset. These receipts are
in deployment.local_outbox_delivery, keyed by broker ID and event ID. They do not mark
the outbox as cloud-published; Event Hubs remains a later integration.

The consumer commits raw records to Delta before advancing its durable queue offset.
If it crashes between those steps, replay merges the same source positions without
adding duplicates. Earlier manual previews may also contain those business events at
different transport positions; raw Bronze retains these distinct deliveries for later
Silver event-ID deduplication.

Batch files are immutable daily exports under data/landing/batch/scheduled/<date>/r0001/.
Repeated checks do not create another export for an unchanged day. Late transactions
for an already exported day create a correction snapshot r0002, preserving r0001.
Reference files describe source state when exported, not reconstructed historical
master state at midnight. Silver will deduplicate repeated events in correction snapshots.

CDC reads the existing native capture tables by LSN and reuses data/state/cdc.json.
It preserves snapshot and INSERT/UPDATE-before/UPDATE-after/DELETE records as supplied
by SQL. For sales, balance updates yield 3/4 images; movement ledger inserts yield 2.
A retention gap is an error requiring controlled recovery, never permission to skip ahead.

API, batch, CDC and earlier manual stream files are published with manifests. New
scheduled deliveries stage privately and become visible through an atomic directory
rename. Incomplete staging directories are ignored. File receipts advance only after
Delta commit. Source identity checks reject another epoch/database's data.

## What to open

| Path | Contents |
|---|---|
| data/preview/live/ | Latest readable records for all four sources |
| data/landing/api/scheduled/ | API observations by task sequence |
| data/landing/batch/scheduled/ | Daily sales/control/reference exports |
| data/landing/stream/local-broker.sqlite | Durable queue and consumer offset |
| data/landing/cdc/changes/ | Native LSN intervals |
| data/bronze/ | Actual Delta tables |
| data/state/runtime/status.json | Runner state, heartbeat and last shutdown result |
| data/state/runtime/local.sqlite | Pending requests, task sequences and daily export ledger |
| data/state/ingest.sqlite | Committed file-delivery receipts |

Inspect creates readable copies; it does not itself ingest. To retry ingestion while the
runner is stopped, use run.ps1 ingest. This drains all published local sources, rather
than only the last manual run. Manual ingest/generate are rejected while the live runner
owns the writer lock. Do not delete the queue, checkpoints or journals to clear a retry.

## Tests and current verification

The normal profile uses actual UTC time and the India daily cutoff. The test profile
uses real random 1-2 second sales delays, short polling intervals, and a 10x simulated
calendar to cross midnight in seconds. Its virtual calendar pauses between graceful runs.
It requires seeded simulation time sufficiently behind actual time; it is a bounded test,
not the normal running mode.

```powershell
.\run.ps1 start -Profile test -DurationSeconds 30
.\.venv\Scripts\python.exe scripts/checks/verify_runtime_local.py --profile test
```

The verified test covered midnight export timing, both channel stock changes, native CDC
before/after reconciliation, real local loyalty HTTP, product-cache acquisition, durable
queue delivery, independent repeated ingestion, restart, explicit stop and second-writer
rejection. Current-day offline sales correctly wait for the next daily export while their
inventory changes are already present through CDC. Detailed results are in
data/state/runtime/verification.json and data/state/runtime/stop-check.json.

Unit tests also inject a crash after Delta commit but before offset acknowledgment, a
failed Delta file write, an abandoned staging directory, pending-task recovery and late
daily corrections. The older RetailPS07 database and archived outputs remain separate.

The source-scheduler checkpoint had 69 passing tests; the full project now has 89 passing tests. The bounded integration runs created
26 online and 26 offline orders. All 120 sale inventory movements and 240 balance
update images reconciled; 59 new online lines and 5 closed-day offline lines landed
in Bronze. The 56 current-day offline lines correctly wait for their next daily export.
Ten real local loyalty HTTP collections and cached product acquisition were verified.
Restart, explicit stop, second-writer rejection and zero-row replay passed. The legacy
27 SQL/control tables and 103 archived data files remain unchanged.
