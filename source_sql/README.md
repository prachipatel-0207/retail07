# Inventory-only SQL Server source

The active databases are `RetailPS07Simple` (DEV), `RetailPS07QA` (QA) and `RetailPS07Prod` (PROD). Python/file stores own sales, customers, products, promotions, loyalty, returns, orders, counts and the online outbox. SQL owns current stock, immutable movements and genuine CDC.

Run from the project with an explicit database:

```powershell
.\source_sql\apply.ps1 -Database RetailPS07Simple -EnableCdc
.\source_sql\apply.ps1 -Database RetailPS07QA -EnableCdc
```

The default is DEV. PROD is deployed; future PROD schema setup requires an approved QA-accepted release passed with `-ApprovedProdRelease <release-folder>`. Use the guarded promotion flow in [PROD_ROLLOUT.md](../docs/PROD_ROLLOUT.md). The historical `RetailPS07` database is retained separately and was not migrated.

Application tables:

- `dbo.inventory_balance`
- `dbo.inventory_movement`

Minimal support:

- `deployment.source_dataset`: source incarnation and initial seed digest.
- `deployment.inventory_requests`: idempotent atomic inventory-command receipts.
- `deployment.cdc_fence`: capture/bootstrap synchronization.
- `deployment.schema_migrations`: schema/migration audit.

SQL Server also manages CDC change/metadata tables and capture/cleanup jobs. These are required platform objects, not redundant retail master tables. SQL Server Agent must be running for capture. This setup script does not restart services or modify Azure resources/billing.

To inspect business tables in SSMS:

```sql
SELECT SCHEMA_NAME(schema_id) AS schema_name, name
FROM sys.tables
WHERE is_ms_shipped = 0 AND schema_id = SCHEMA_ID('dbo')
ORDER BY name;
```

The result is the two inventory tables. Their captured inserts/updates/deletes land in the two business capture instances; the private fence has its own control capture instance. A sale validates in Python, persists a pending file request, atomically changes SQL stock/movements with a retry receipt, then publishes its file state. No SQL sale table is required.

Files:

- `00_create_database.sql`: create the explicitly selected database if absent.
- `01_create_source_tables.sql`: minimal schema, inventory constraints and support.
- `02_enable_cdc.sql`: native capture configuration for the two inventory tables.
- `03_verify_schema.sql`: reject unexpected non-inventory application tables.
- `04_test_constraints.sql`: rollback-only negative quantity, reservation and cost tests.

Existing full retail databases require the reviewed file migration; initial schema setup refuses to overwrite them. Migration archives retain original rows, schema scripts and hashes. [Migration, file ownership and recovery guide](../docs/INVENTORY_ONLY_SOURCE.md).
