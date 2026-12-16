# Inventory-only SQL source and Python/file generators

Current update, 16 December 2026: DEV, QA and PROD use independent Python/file sources and inventory-only SQL databases. Fresh `RetailPS07Prod` has twenty-four stock keys and passed native four-source, Silver and Gold acceptance; no QA transactions or inventory balances were copied. The retirement counts below describe the earlier DEV/QA migration, not fresh PROD setup. See [PROD_ROLLOUT.md](PROD_ROLLOUT.md) for evidence.

Source architecture introduced 11 December 2026:

```text
Python/file retail source
  ├─ product-response replay + local customer REST API → API files
  ├─ frozen offline sale lines + controls + reference snapshots → batch files
  ├─ durable online outbox → Event Hubs
  └─ validated, idempotent stock commands → SQL inventory → genuine CDC files

API/batch/CDC files → ADLS → independent Bronze jobs
Event Hubs → stream Bronze job
Bronze + ADLS reference files → Silver → existing Gold views
```

## SQL responsibility

Each active database has exactly two application business tables:

- `dbo.inventory_balance`: authoritative current stock keyed by location/product.
- `dbo.inventory_movement`: immutable signed movements and source sequences, with sale/return/receipt IDs as audit values rather than foreign keys to SQL sales tables.

The retained support tables are `deployment.source_dataset`, `deployment.inventory_requests`, `deployment.cdc_fence` and `deployment.schema_migrations`. SQL Server owns its CDC metadata/change tables and platform objects. They must remain.

Nineteen non-inventory business tables and four old support tables were exported and retired in each active database. The historical `RetailPS07` database was not modified. DEV remains `RetailPS07Simple`; QA remains `RetailPS07QA`. Inventory contents and both CDC capture instances were retained; source epochs and existing cloud checkpoints were not reset.

## File source responsibility

DEV uses `data/source/`; QA uses `data/environments/qa/source/`:

| Path | Purpose |
|---|---|
| `state.json` | Current authoritative retail source document: masters, purchases with frozen denormalized lines, memberships/points, online outbox, returns, orders, counts and retry receipts |
| `masters/*.ndjson` | Readable initial/migrated master snapshots; current evolving state is in state.json |
| `pending.json` | One recoverable source transaction waiting for inventory/file completion; normally absent |
| `journal/*.json` | Durable committed request hashes, stock commands, results and integrity hashes |
| `migration-backup/` | Verified original SQL rows and original schema scripts |
| `migration.json` | Migration identity, archive hashes and inventory-before/after evidence |
| `migration-complete.json` | Exact retired-table list and unchanged-inventory cleanup evidence |

The business source is JSON files, not a relocated relational retail database. Existing small SQLite files still provide local transport offsets and scheduler/verification checkpoints.

The generator looks up products, customers, promotions and policies in the file source. The customer/loyalty HTTP API reads files and works without a SQL connection. Batch exports read frozen file-source sale lines. Online publishing reads the file outbox and records delivery receipts in the file state. Related exports retain the previous NDJSON contracts, including current reference snapshots for ADLS.

SQL remains involved when inventory must change, and when genuine CDC is extracted. Source identifiers such as `source_system=RETAIL_SQL` remain unchanged for compatibility with existing event IDs, dimensions and history; they do not mean non-inventory records are still stored in SQL.

## Recoverable purchase protocol

1. Acquire the environment's file-source lock and recover any pending request.
2. Validate the full purchase, customer, products, promotion, amounts and available stock in Python. Prepare its frozen sale documents, points, outbox entries and stock commands.
3. Atomically persist the pending request with source identity and state/command integrity hashes.
4. SQL atomically applies every stock command and movement plus one `inventory_requests` receipt. A failed line rolls back the complete SQL inventory request. Repeating an already-committed request does not deduct stock again.
5. Atomically replace the committed JSON state, save its request journal and clear the pending request.

A crash after SQL commit but before file commit leaves the previous complete file state visible. Recovery resends the identical idempotent SQL request and finishes the saved JSON state. Export/API readers never publish the uncommitted draft. A failed recovery remains visible for investigation; files and SQL are not claimed to share a distributed database transaction.

Anonymous/member purchases, points and tier calculation, promotions, partial returns/refund limits, replenishment/receipt delays and independent physical-count state retain their existing rules. Returns and physical counts remain explicit source commands; this change does not claim new continuous schedules for them.

## Entry points

The simple commands and frequencies stay the same:

```powershell
.\flow.ps1 test -Environment dev -MaxStarts 6
.\flow.ps1 verify -Environment dev
.\flow.ps1 test -Environment qa -MaxStarts 6
.\flow.ps1 verify -Environment qa
```

These commands consume existing trial credits when they start Databricks jobs. Native source acceptance normally uses four Bronze starts and one Silver start. The optional sixth slot permits a bounded retry; the common 12-start daily cap remains in force. Gold SQL did not change and existing views follow the new Silver publication without reinstalling them.

For local-only source acceptance, including genuine local SQL CDC:

```powershell
.\.venv\Scripts\python.exe scripts/checks/verify_file_sources.py --environment dev
.\.venv\Scripts\python.exe scripts/checks/verify_file_sources.py --environment qa
```

By default the local verifier rechecks its saved test. Use `--new-test` deliberately to create new purchases. Reports are `data/state/source-refactor-verification.json` and the equivalent QA path. The original SQL-only and denormalized-source verifier entry points now route to this current verifier.

New installations use `source_sql/apply.ps1` with an explicit active database and then load their reference seed through the Python business source. Re-running setup on the reduced database does not recreate the retired tables. PROD setup/execution remains blocked.

The migration commands are `python -m retail.source_migration prepare --environment dev|qa` and `cleanup`. Cleanup requires matching successful local four-source evidence and verifies all archived hashes and current inventory. Do not edit/delete the source state, request receipts, pending journal, archive or CDC cursor to bypass an error. The archive is retained for audit/manual recovery; there is no automatic destructive rollback command.

## Implementation map

- `file_source.py`: environment binding, JSON state, locking, request journal, outbox/exports and interrupted-commit recovery.
- `file_business.py`: purchase, promotion, loyalty, return, receipt, replenishment and count rules in Python.
- `business.py` / `business_types.py`: stable entry point and shared money/date/identity functions.
- `sources.py`: inventory SQL reads, atomic stock command receipts and native CDC access.
- `source_migration.py`: archived export, inventory equality evidence and guarded retirement.
- `local_runtime.py`, `local_workflow.py`, `simulator.py`: generation and scheduling through the new source.
- `loyalty_api.py`: file-backed paginated HTTP source.
- `pipeline_cli.py`: file-backed reference/related exports.
- `trial_cloud.py`, `full_flow.py`: file-outbox publication and backlog tracking.
- `tests/test_file_business.py`: interrupted commits, no partial stock, exact retries, returns, replenishment, count isolation and file API independence.

## Local verification

Both environments passed API, offline batch, online broker, inventory CDC 3/4, exact test replay and SQL-command retry checks before and after retirement. Both local Silver builds accepted the new source format. QA's concurrent six-second scheduler smoke exercised online/offline generation, APIs, batch checking, local publishing, CDC, ingestion and replenishment with no fatal errors. A real SQL two-line rejection rolled back its earlier stock update/movement and left no request receipt. The fresh inventory DDL compiled in a rollback-only transaction, and the inventory constraint rejection checks passed.

All 176 unit tests pass, including exact acceptance counts beyond the bounded recent-record preview. The enabled Free Trial/spending limit On was verified before cloud acceptance. No subscription, payment, offer, SKU/capacity, new workspace/storage account/namespace or billing settings were changed. The shared daily cap limits starts, not dollar use; the remaining balance is not assumed to be the original $200.

## Native Databricks acceptance - 11 December 2026

Both DEV and QA passed all ten source checks after SQL retirement. Four independent Bronze jobs succeeded in each environment, followed by successful Silver publication. Each new two-line online basket and three-line offline basket was found in Bronze, Silver and inventory movements; all five changed inventory keys matched SQL quantities and movement sequences. Native CDC includes insert (2), update-before (3) and update-after (4).

DEV test: `cc5aab728aa14da08b7eae2f4962c80b`. QA test: `1ab679dfa993447fba9710e9c80f51d6`. Evidence is under `data/state/all-sources-test-verification.json` and `data/environments/qa/state/all-sources-test-verification.json`; exact query examples are the corresponding `preview/cloud-test.sql` files. QA's accepted sale-line count rose from 10 to 66, including retained local test history. No purchases were discarded to make counts match.

The initial DEV verifier used only a 20-row report preview, so retained history hid some test records even though ingestion and Silver succeeded. Version 0.9.1 adds exact per-sale evidence counts and a regression test. One additional DEV Silver run verified the existing sealed cohort without regenerating purchases or rerunning successful Bronze jobs. The immutable 0.9.1 wheel SHA-256 is `0e7c51da3cb34da16945006de94c8e689496b2825e25c5a61b78a665a35c1fbb`; this release is deployed to both environments.

Acceptance consumed eleven starts in total on 11 December: six DEV, including that verification rerun, and five QA. The shared twelve-start cap remains unchanged. Gold views follow the current Silver publication; Gold was not reinstalled or freshly revalidated because its logic did not change. All bounded acceptance runs completed.

The final read-only audit passed: exact two-business/four-support table sets in both active databases; both inventory capture flags enabled; all migration archive hashes intact; no pending file commits; all latest project jobs successful; different native publication IDs and all ten checks passing per environment. QA files/inventory remained unchanged during DEV acceptance, and DEV files/inventory/publication remained unchanged during QA acceptance. The audit is `data/state/source-refactor/final-audit.json`. The subscription remained Enabled / FreeTrial / spending limit On.
