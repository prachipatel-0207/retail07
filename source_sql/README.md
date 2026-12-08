# Current isolated source

The simplified workflow uses RetailPS07Simple / retail-simple-v1. Initialize it with:

    .\source_sql\apply.ps1 -Database RetailPS07Simple -EnableCdc

The script renders the original migrations for one of the two explicitly allowed project
databases. It preserves the original SQL files and never drops an existing database.
The older RetailPS07 source is retained separately. The notes below describe its original
setup and shared instance prerequisites; use the explicit Database parameter for the new source.

# Operational SQL Server source schema

Target: local default SQL Server instance (`localhost`), dedicated `RetailPS07` database.
Authentication: current Windows identity. The scripts contain no passwords. `-C` trusts
the local server certificate for this development connection; do not copy that policy to Azure.

## Apply from PowerShell at the repository root

```powershell
.\source_sql\apply.ps1 -Server localhost
```

The default command applies/verifies tables only. Add `-EnableCdc` only after resolving
the instance-name issue documented in `docs/sql_server_status.md`.

The scripts create 21 source `dbo` tables and one `deployment.schema_migrations` control
table, with enforced PK/FK/unique/check constraints. No user database is dropped, and no
business data is loaded. The initial migration refuses to apply over pre-existing dbo
tables without this project's migration record. Re-running migration 001 is a no-op;
the separate verification still checks types, lengths, nullability and constraint counts.

## Files

- `00_create_database.sql`: create only the dedicated database if missing.
- `01_create_source_tables.sql`: transactional v1 operational DDL and indexes.
- `02_enable_cdc.sql`: enable native SQL CDC for inventory_balance and inventory_movement.
- `03_verify_schema.sql`: compare the actual database to the expected source columns/keys.
- `04_test_constraints.sql`: six expected-failure tests; all fixtures roll back.

The dedicated RetailPS07 database is owned by the built-in SQL administrator login
(sid 0x01, normally sa). This avoids an unresolved legacy Windows owner during CDC
initialization; no login is enabled or password/authentication setting changed.

CDC creates its own `cdc` change/metadata tables and Agent capture/cleanup jobs. SQL Server
Agent must run for asynchronous capture. This deployment does not start a server-wide
service. Configuration alone is not proof of captured I/U/D; that demonstration follows
source seeding/transaction implementation. The extractor must respect the actual CDC
retention window and coordinate its initial snapshot/LSN boundary.

## Business rules requiring the next source transaction layer

Cross-row rules cannot be satisfied by a CHECK constraint alone: cumulative return quantity,
original-price refund allocation, outstanding replenishment orders, stock/points/outbox
atomicity, completed basket line counts and movement/product/origin consistency. These
need locked/atomic source procedures and transaction tests before we generate purchases.
Goods receipt line/header order consistency is already enforced with a composite FK.
Zero-point earns create no points ledger row; original sale lines may still earn zero.

Current result: source tables are created, seed is loaded, source transactions tested,
and native CDC is enabled and captured real I/U/D. The instance-name repair and Agent start
were approved and completed. See docs/sql_server_status.md and START_HERE.md.
