-- All fixtures roll back. This does not generate committed CDC business events.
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

SET XACT_ABORT ON;
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at) VALUES('SCHEMA-TEST-P2','SCHEMA-TEST-SKU',NULL,N'Other',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: duplicate SKU',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%UQ_product_sku%'
     THROW;
 PRINT 'PASS: duplicate SKU';
END CATCH;
GO
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES('UNKNOWN-LOC','SCHEMA-TEST-P',100,0,50,0,SYSUTCDATETIME());
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: unknown inventory location',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%FK_inventory_balance_location_id%'
     THROW;
 PRINT 'PASS: unknown inventory location';
END CATCH;
GO
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-P',-1,0,50,0,SYSUTCDATETIME());
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: negative inventory',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%CK_inventory_balance_stock%'
     THROW;
 PRINT 'PASS: negative inventory';
END CATCH;
GO
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-P',10,11,50,0,SYSUTCDATETIME());
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: over-reservation',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%CK_inventory_balance_stock%'
     THROW;
 PRINT 'PASS: over-reservation';
END CATCH;
GO
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.supplier VALUES('SCHEMA-TEST-SUP',N'Test supplier',1); INSERT dbo.inventory_policy VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-P',100,1.1000,120,'SCHEMA-TEST-SUP',1,SYSUTCDATETIME());
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: invalid replenishment threshold',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%CK_inventory_policy_rules%'
     THROW;
 PRINT 'PASS: invalid replenishment threshold';
END CATCH;
GO
BEGIN TRY
 BEGIN TRANSACTION;
 INSERT dbo.product(product_id,sku,barcode,product_name,brand,category,unit_of_measure,list_price,unit_cost,currency,is_active,updated_at)
VALUES('SCHEMA-TEST-P','SCHEMA-TEST-SKU',NULL,N'Test product',NULL,N'Test','EA',100,50,'INR',1,SYSUTCDATETIME());
INSERT dbo.location(location_id,location_code,location_name,location_type,region,time_zone,open_date,close_date,is_active,updated_at)
VALUES('SCHEMA-TEST-LOC','SCHEMA-TEST-LOC',N'Test store','STORE',N'Test','Asia/Kolkata','2024-01-01',NULL,1,SYSUTCDATETIME());

 INSERT dbo.sale_header VALUES('SCHEMA-TEST-SALE','SCHEMA-TEST-RECEIPT','STORE','SCHEMA-TEST-LOC',NULL,SYSUTCDATETIME(),'2026-11-23','INR','COMPLETED',1,SYSUTCDATETIME()); INSERT dbo.sale_line VALUES('SCHEMA-TEST-SALE',1,'SCHEMA-TEST-P','SCHEMA-TEST-LOC',2,100,NULL,NULL,200,0,190,0,190,0,1);
 ROLLBACK;
 THROW 51001, 'Expected constraint rejection: invalid sale monetary equation',1;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 IF ERROR_NUMBER() NOT IN (547,2601,2627) OR ERROR_MESSAGE() NOT LIKE '%CK_sale_line_equations%'
     THROW;
 PRINT 'PASS: invalid sale monetary equation';
END CATCH;
GO
PRINT 'All 6 SQL constraint rejection tests passed; fixtures were rolled back.';
GO
