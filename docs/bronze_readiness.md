# Bronze readiness — 23 November 2026

Update, 26 November 2026: ADLS and Event Hubs are now provisioned in the protected
Free Trial. See [trial_cloud.md](trial_cloud.md) for the four-source cloud bridge.
The historical "Still requires Azure" list below predates that implementation.
Update, 27 November: the existing ps07retail workspace is available on the same
protected trial. Its native serverless Bronze bundle is now deployed; see
databricks_bronze.md for the current commands and verification reports.

Native acceptance on 27 November passed for API, batch, CDC and direct Event Hubs
Kafka streaming, followed by an unchanged all-source replay. There are 18 managed
Bronze tables (15 populated). Native reports and SQL-stock verification are saved
under data/state/databricks/; the subscription remained Free Trial/limit On.

## Implemented and verified locally

The current local workflow uses run.ps1 and data/; see ../START_HERE.md. Historical
generated/ test stores are preserved separately. All four sources are retained.

- Reference seed generation, cache audit, schemas, manifest integrity and atomic source request identities.
- SQL source epoch registration and initial stock load; 21 retail dbo tables and source controls.
- Approved SQL name repair/restart; SQL Server Agent running and native inventory CDC enabled.
- Store/warehouse purchase transactions, promotions, loyalty earn/reversal and tier updates.
- Partial sellable/cross-location and damaged returns, oversell rollback and over-return rejection.
- Refill threshold/outstanding-order protection, lead time and receipt movements.
- Independent private physical stock and measured count loss.
- Source API, offline batch, online outbox and native CDC extraction scripts.
- CDC consistent snapshot/capture fence and durable local spool cursor.
- Local raw Delta ingestion with metadata, malformed input retention and restart/replay checks.
- ADLS SDK publication implementation; staged upload/atomic-ready behavior tested with a controlled adapter.
- Databricks wheel jobs for API/batch/CDC files and Kafka streaming, environment catalogs and checkpoints.
- CI definition and offline deployment wiring tests.

## Verification boundary

89 automated local tests currently pass (plus six SQL constraint tests and seven grouped
live-SQL acceptance checks). Real local loyalty HTTP and one public OFF HTTP request succeeded.
Native SQL I/U/D capture is real. Local Delta stores are real. Streaming offsets in the local
acceptance use labeled fixtures built from real SQL outbox payloads; no Event Hubs send occurred.
ADLS SDK boundary tests are controlled adapters; no live ADLS upload occurred.

## Still requires Azure

Actual ADLS/Event Hubs provisioning, identity/secret setup, native workspace bundle validation,
Databricks deployment/execution, live Kafka consumption, Unity Catalog permission tests and
cost/performance verification. Account/billing settings were not changed.

## Next milestone

Silver facts/dimensions, SCD2, quality gate, full quarantine replay and Gold KPI/reporting views.
Million-row throughput and operational recovery SLAs are unmeasured. Physical Gold marts are
excluded per the user's latest layer decision. See START_HERE.md and the generated JSON reports.

Current simplified runs are isolated in RetailPS07Simple (retail-simple-v1). Earlier
shared-source data is archived under archive/pre-isolation-20261123-v1/data/. The old
RetailPS07 database is retained; legacy acceptance statistics describe that older source.

The automatic local runner is implemented: independent online/offline producers, daily
closed-day exports, API collection, native CDC polling, a durable local stream queue
and checkpointed Bronze ingestion. See local_scheduler.md. Continuous local streaming
is verified; live Azure Event Hubs and Databricks remain unverified.

Local Silver is implemented and separately verified: conformed SCD dimensions, keyed
sales/returns facts, ordered CDC stock/history, movement-based daily stock, original-
payload quarantine, expiry, audited correction and reprocessing. See local_silver.md.
The current full test suite contains 89 passing tests; earlier Bronze-only counts are
historical checkpoints. No Azure deployment or distributed scale test was performed.
