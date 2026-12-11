USE [RetailPS07];
GO
SET NOCOUNT ON;
IF OBJECT_ID('dbo.inventory_balance','U') IS NULL OR OBJECT_ID('dbo.inventory_movement','U') IS NULL
 THROW 51000,'Both inventory tables are required.',1;
IF EXISTS(SELECT 1 FROM sys.tables WHERE schema_id=SCHEMA_ID('dbo') AND is_ms_shipped=0 AND name NOT IN ('inventory_balance','inventory_movement'))
 THROW 51000,'Non-inventory application tables remain. Complete the reviewed file-source migration.',1;
IF OBJECT_ID('deployment.inventory_requests','U') IS NULL OR OBJECT_ID('deployment.source_dataset','U') IS NULL
 THROW 51000,'Inventory command or dataset support is missing.',1;
SELECT s.name schema_name,t.name table_name,t.is_tracked_by_cdc
 FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
 WHERE t.is_ms_shipped=0 AND s.name IN ('dbo','deployment') ORDER BY s.name,t.name;
PRINT 'Verified inventory-only application schema; SQL-managed CDC objects are retained.';
