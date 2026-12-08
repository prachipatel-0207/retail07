-- Configures capture only. Does not start/stop server-wide services.
USE [RetailPS07];
GO
SET NOCOUNT ON;
SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
SET ANSI_PADDING ON;
SET ANSI_WARNINGS ON;
SET ARITHABORT ON;
SET CONCAT_NULL_YIELDS_NULL ON;
SET NUMERIC_ROUNDABORT OFF;

BEGIN TRY
IF @@SERVERNAME <> CONVERT(sysname,SERVERPROPERTY('ServerName'))
    THROW 51000, 'CDC requires correcting stale local SQL server-name metadata first. See docs/sql_server_status.md.',1;
IF OBJECT_ID(N'deployment.schema_migrations',N'U') IS NULL
    THROW 51000, 'Project migration ownership record is missing.', 1;
-- A SQL-login owner avoids this machine's unresolved legacy Windows-owner SID/name.
DECLARE @stable_owner sysname = (SELECT name FROM sys.server_principals WHERE sid=0x01);
IF @stable_owner IS NULL THROW 51000, 'Built-in SQL owner was not found.',1;
IF (SELECT owner_sid FROM sys.databases WHERE database_id=DB_ID())<>0x01
BEGIN
    DECLARE @owner_sql nvarchar(500)=N'ALTER AUTHORIZATION ON DATABASE::[RetailPS07] TO '+QUOTENAME(@stable_owner)+N';';
    EXEC(@owner_sql);
END;
IF OBJECT_ID(N'dbo.inventory_balance',N'U') IS NULL OR OBJECT_ID(N'dbo.inventory_movement',N'U') IS NULL
    THROW 51000, 'Apply the source schema before enabling CDC.', 1;
IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()) = 0
    EXEC sys.sp_cdc_enable_db;
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.inventory_balance') AND is_tracked_by_cdc = 1)
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'inventory_balance',
        @capture_instance=N'dbo_inventory_balance', @role_name=N'retail_cdc_reader', @supports_net_changes=0;
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.inventory_movement') AND is_tracked_by_cdc = 1)
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'inventory_movement',
        @capture_instance=N'dbo_inventory_movement', @role_name=N'retail_cdc_reader', @supports_net_changes=0;
SELECT DB_NAME() AS database_name, is_cdc_enabled FROM sys.databases WHERE database_id=DB_ID();
SELECT capture_instance, OBJECT_SCHEMA_NAME(source_object_id) AS source_schema,
       OBJECT_NAME(source_object_id) AS source_table, supports_net_changes FROM cdc.change_tables;
PRINT 'CDC configured. A stopped SQL Server Agent means asynchronous capture is not running.';
END TRY
BEGIN CATCH
    THROW;
END CATCH;
GO
