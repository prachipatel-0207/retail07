USE [RetailPS07];
GO
SET NOCOUNT ON;
SET ANSI_NULLS ON; SET QUOTED_IDENTIFIER ON; SET ANSI_PADDING ON; SET ANSI_WARNINGS ON;
SET ARITHABORT ON; SET CONCAT_NULL_YIELDS_NULL ON; SET NUMERIC_ROUNDABORT OFF;
DECLARE @cases TABLE(id int PRIMARY KEY,statement nvarchar(max));
INSERT @cases VALUES
(1,N'INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES(''VERIFY'',''NEGATIVE'',-1,0,1,1,SYSUTCDATETIME())'),
(2,N'INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES(''VERIFY'',''RESERVED'',1,2,1,1,SYSUTCDATETIME())'),
(3,N'INSERT dbo.inventory_balance(location_id,product_id,on_hand_qty,reserved_qty,unit_cost,last_movement_seq,updated_at) VALUES(''VERIFY'',''COST'',1,0,-1,1,SYSUTCDATETIME())');
DECLARE @id int=1,@sql nvarchar(max),@rejected bit;
WHILE @id<=3
BEGIN
 SELECT @sql=statement FROM @cases WHERE id=@id;
 SET @rejected=0;
 BEGIN TRY
  BEGIN TRANSACTION;
  EXEC sp_executesql @sql;
  ROLLBACK;
 END TRY
 BEGIN CATCH
  IF @@TRANCOUNT>0 ROLLBACK;
  IF ERROR_NUMBER() NOT IN (547,2601,2627) THROW;
  SET @rejected=1;
 END CATCH;
 IF @rejected=0 THROW 51000,'An invalid inventory row was accepted.',1;
 SET @id+=1;
END;
PRINT 'Three inventory rejection checks passed; all test transactions rolled back.';
