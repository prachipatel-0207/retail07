-- Minimal source schema: inventory authority and native CDC support only.
USE [RetailPS07];
GO
SET XACT_ABORT ON;
SET NOCOUNT ON;
IF OBJECT_ID('dbo.sale_header','U') IS NOT NULL
 THROW 51000,'Existing retail source requires the reviewed Python/file migration before minimal schema setup.',1;
IF SCHEMA_ID('deployment') IS NULL EXEC('CREATE SCHEMA deployment AUTHORIZATION dbo');
IF OBJECT_ID('deployment.schema_migrations','U') IS NULL
 CREATE TABLE deployment.schema_migrations(version varchar(80) PRIMARY KEY,applied_at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),description nvarchar(400) NOT NULL);
IF OBJECT_ID('deployment.source_dataset','U') IS NULL
 CREATE TABLE deployment.source_dataset(slot int PRIMARY KEY CHECK(slot=1),source_epoch varchar(80) NOT NULL,seed_digest char(64) NOT NULL);
IF OBJECT_ID('deployment.inventory_requests','U') IS NULL
 CREATE TABLE deployment.inventory_requests(request_id varchar(80) PRIMARY KEY,request_hash char(64) NOT NULL,command_count int NOT NULL,committed_at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());
IF OBJECT_ID('dbo.inventory_balance','U') IS NULL
 CREATE TABLE dbo.inventory_balance(
 location_id varchar(40) NOT NULL,product_id varchar(40) NOT NULL,
 on_hand_qty int NOT NULL CHECK(on_hand_qty>=0),reserved_qty int NOT NULL CHECK(reserved_qty>=0),
 unit_cost decimal(18,4) NOT NULL CHECK(unit_cost>0),last_movement_seq bigint NOT NULL CHECK(last_movement_seq>=1),
 updated_at datetime2(3) NOT NULL,row_version rowversion NOT NULL,
 PRIMARY KEY(location_id,product_id),CHECK(reserved_qty<=on_hand_qty));
IF OBJECT_ID('dbo.inventory_movement','U') IS NULL
 CREATE TABLE dbo.inventory_movement(
 movement_id varchar(40) PRIMARY KEY,location_id varchar(40) NOT NULL,product_id varchar(40) NOT NULL,
 movement_seq bigint NOT NULL CHECK(movement_seq>=1),effective_ts datetime2(3) NOT NULL,movement_type varchar(30) NOT NULL,
 signed_qty int NOT NULL CHECK(signed_qty<>0),unit_cost decimal(18,4) NOT NULL CHECK(unit_cost>0),
 sale_id varchar(40) NULL,sale_line_no int NULL,return_id varchar(40) NULL,return_line_no int NULL,
 receipt_id varchar(40) NULL,receipt_line_no int NULL,transfer_id varchar(40) NULL,adjustment_reason varchar(100) NULL,
 created_at datetime2(3) NOT NULL,UNIQUE(location_id,product_id,movement_seq));

-- Preserve the inventory business checks without master/sales foreign keys.
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_balance') AND name='CK_inventory_balance_stock')
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [CK_inventory_balance_stock] CHECK (on_hand_qty >= 0 AND reserved_qty >= 0 AND reserved_qty <= on_hand_qty);
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_balance') AND name='CK_inventory_balance_cost_seq')
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [CK_inventory_balance_cost_seq] CHECK (unit_cost > 0 AND last_movement_seq >= 0);
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_quantity_seq')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_quantity_seq] CHECK (movement_seq > 0 AND signed_qty <> 0 AND unit_cost > 0);
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_type')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_type] CHECK (movement_type IN ('OPENING','RECEIPT','SALE_ISSUE','SELLABLE_RETURN','TRANSFER_IN','TRANSFER_OUT','APPROVED_ADJUSTMENT'));
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_sign')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_sign] CHECK ((movement_type IN ('OPENING','RECEIPT','SELLABLE_RETURN','TRANSFER_IN') AND signed_qty > 0) OR (movement_type IN ('SALE_ISSUE','TRANSFER_OUT') AND signed_qty < 0) OR movement_type = 'APPROVED_ADJUSTMENT');
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_sale_pair')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_sale_pair] CHECK ((sale_id IS NULL AND sale_line_no IS NULL) OR (sale_id IS NOT NULL AND sale_line_no IS NOT NULL));
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_return_pair')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_return_pair] CHECK ((return_id IS NULL AND return_line_no IS NULL) OR (return_id IS NOT NULL AND return_line_no IS NOT NULL));
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_receipt_pair')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_receipt_pair] CHECK ((receipt_id IS NULL AND receipt_line_no IS NULL) OR (receipt_id IS NOT NULL AND receipt_line_no IS NOT NULL));
IF NOT EXISTS(SELECT 1 FROM sys.check_constraints WHERE parent_object_id=OBJECT_ID('dbo.inventory_movement') AND name='CK_inventory_movement_origin')
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_origin] CHECK ((movement_type = 'SALE_ISSUE' AND sale_id IS NOT NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'SELLABLE_RETURN' AND return_id IS NOT NULL AND sale_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'RECEIPT' AND receipt_id IS NOT NULL AND sale_id IS NULL AND return_id IS NULL AND transfer_id IS NULL) OR (movement_type IN ('TRANSFER_IN','TRANSFER_OUT') AND transfer_id IS NOT NULL AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL) OR (movement_type = 'APPROVED_ADJUSTMENT' AND adjustment_reason IS NOT NULL AND LEN(LTRIM(RTRIM(adjustment_reason))) > 0 AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'OPENING' AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL));
IF NOT EXISTS(SELECT 1 FROM deployment.schema_migrations WHERE version='005_inventory_only')
 INSERT deployment.schema_migrations(version,description) VALUES('005_inventory_only','Inventory and idempotent command receipts only; other source data belongs to Python/files');
PRINT 'Minimal inventory/CDC source schema ready. No sales or master tables created.';
