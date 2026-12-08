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

DECLARE @expected TABLE(table_name sysname, column_name sysname, type_name sysname,
 max_length int, precision_value int, scale_value int, is_nullable bit);
INSERT @expected VALUES
('product','product_id','varchar',40,-1,-1,0),
('product','sku','varchar',40,-1,-1,0),
('product','barcode','varchar',32,-1,-1,1),
('product','product_name','nvarchar',500,-1,-1,0),
('product','brand','nvarchar',240,-1,-1,1),
('product','category','nvarchar',240,-1,-1,0),
('product','unit_of_measure','varchar',10,-1,-1,0),
('product','list_price','decimal',-2,18,2,0),
('product','unit_cost','decimal',-2,18,4,0),
('product','currency','char',3,-1,-1,0),
('product','is_active','bit',-2,-1,-1,0),
('product','updated_at','datetime2',-2,-1,3,0),
('location','location_id','varchar',40,-1,-1,0),
('location','location_code','varchar',30,-1,-1,0),
('location','location_name','nvarchar',300,-1,-1,0),
('location','location_type','varchar',15,-1,-1,0),
('location','region','nvarchar',160,-1,-1,0),
('location','time_zone','varchar',80,-1,-1,0),
('location','open_date','date',-2,-1,-1,0),
('location','close_date','date',-2,-1,-1,1),
('location','is_active','bit',-2,-1,-1,0),
('location','updated_at','datetime2',-2,-1,3,0),
('customer','customer_id','varchar',40,-1,-1,0),
('customer','full_name','nvarchar',300,-1,-1,0),
('customer','email','nvarchar',500,-1,-1,1),
('customer','registered_at','datetime2',-2,-1,3,0),
('customer','is_active','bit',-2,-1,-1,0),
('customer','updated_at','datetime2',-2,-1,3,0),
('loyalty_membership','membership_id','varchar',40,-1,-1,0),
('loyalty_membership','customer_id','varchar',40,-1,-1,0),
('loyalty_membership','enrolled_at','datetime2',-2,-1,3,0),
('loyalty_membership','tier','varchar',15,-1,-1,0),
('loyalty_membership','tier_effective_at','datetime2',-2,-1,3,0),
('loyalty_membership','points_balance','bigint',-2,-1,-1,0),
('loyalty_membership','updated_at','datetime2',-2,-1,3,0),
('promotion','promotion_id','varchar',40,-1,-1,0),
('promotion','rule_version','int',-2,-1,-1,0),
('promotion','promotion_name','nvarchar',300,-1,-1,0),
('promotion','promotion_type','varchar',20,-1,-1,0),
('promotion','discount_pct','decimal',-2,5,2,0),
('promotion','valid_from','datetime2',-2,-1,3,0),
('promotion','valid_to','datetime2',-2,-1,3,0),
('promotion','eligible_channel','varchar',10,-1,-1,0),
('promotion','minimum_line_gross','decimal',-2,18,2,0),
('promotion','maximum_line_discount','decimal',-2,18,2,1),
('promotion','status','varchar',15,-1,-1,0),
('promotion','updated_at','datetime2',-2,-1,3,0),
('promotion_product','promotion_id','varchar',40,-1,-1,0),
('promotion_product','rule_version','int',-2,-1,-1,0),
('promotion_product','product_id','varchar',40,-1,-1,0),
('sale_header','sale_id','varchar',40,-1,-1,0),
('sale_header','receipt_number','varchar',50,-1,-1,0),
('sale_header','channel','varchar',10,-1,-1,0),
('sale_header','selling_location_id','varchar',40,-1,-1,0),
('sale_header','customer_id','varchar',40,-1,-1,1),
('sale_header','sale_ts','datetime2',-2,-1,3,0),
('sale_header','business_date','date',-2,-1,-1,0),
('sale_header','currency','char',3,-1,-1,0),
('sale_header','status','varchar',15,-1,-1,0),
('sale_header','line_count','int',-2,-1,-1,0),
('sale_header','created_at','datetime2',-2,-1,3,0),
('sale_line','sale_id','varchar',40,-1,-1,0),
('sale_line','line_no','int',-2,-1,-1,0),
('sale_line','product_id','varchar',40,-1,-1,0),
('sale_line','fulfillment_location_id','varchar',40,-1,-1,0),
('sale_line','quantity','int',-2,-1,-1,0),
('sale_line','unit_price','decimal',-2,18,2,0),
('sale_line','promotion_id','varchar',40,-1,-1,1),
('sale_line','promotion_rule_version','int',-2,-1,-1,1),
('sale_line','gross_amount','decimal',-2,18,2,0),
('sale_line','discount_amount','decimal',-2,18,2,0),
('sale_line','net_amount_ex_tax','decimal',-2,18,2,0),
('sale_line','tax_amount','decimal',-2,18,2,0),
('sale_line','total_amount','decimal',-2,18,2,0),
('sale_line','points_earned','bigint',-2,-1,-1,0),
('sale_line','revision','int',-2,-1,-1,0),
('inventory_balance','location_id','varchar',40,-1,-1,0),
('inventory_balance','product_id','varchar',40,-1,-1,0),
('inventory_balance','on_hand_qty','int',-2,-1,-1,0),
('inventory_balance','reserved_qty','int',-2,-1,-1,0),
('inventory_balance','unit_cost','decimal',-2,18,4,0),
('inventory_balance','last_movement_seq','bigint',-2,-1,-1,0),
('inventory_balance','updated_at','datetime2',-2,-1,3,0),
('inventory_balance','row_version','timestamp',-2,-1,-1,0),
('inventory_policy','location_id','varchar',40,-1,-1,0),
('inventory_policy','product_id','varchar',40,-1,-1,0),
('inventory_policy','target_stock_qty','int',-2,-1,-1,0),
('inventory_policy','reorder_fraction','decimal',-2,5,4,0),
('inventory_policy','lead_time_minutes','int',-2,-1,-1,0),
('inventory_policy','preferred_supplier_id','varchar',40,-1,-1,0),
('inventory_policy','is_enabled','bit',-2,-1,-1,0),
('inventory_policy','updated_at','datetime2',-2,-1,3,0),
('supplier','supplier_id','varchar',40,-1,-1,0),
('supplier','supplier_name','nvarchar',300,-1,-1,0),
('supplier','is_active','bit',-2,-1,-1,0),
('replenishment_order','order_id','varchar',40,-1,-1,0),
('replenishment_order','supplier_id','varchar',40,-1,-1,0),
('replenishment_order','destination_location_id','varchar',40,-1,-1,0),
('replenishment_order','created_at','datetime2',-2,-1,3,0),
('replenishment_order','expected_at','datetime2',-2,-1,3,0),
('replenishment_order','status','varchar',20,-1,-1,0),
('replenishment_order','idempotency_key','varchar',100,-1,-1,0),
('replenishment_order_line','order_id','varchar',40,-1,-1,0),
('replenishment_order_line','line_no','int',-2,-1,-1,0),
('replenishment_order_line','product_id','varchar',40,-1,-1,0),
('replenishment_order_line','ordered_qty','int',-2,-1,-1,0),
('replenishment_order_line','received_qty','int',-2,-1,-1,0),
('replenishment_order_line','cancelled_qty','int',-2,-1,-1,0),
('replenishment_order_line','unit_cost','decimal',-2,18,4,0),
('goods_receipt','receipt_id','varchar',40,-1,-1,0),
('goods_receipt','order_id','varchar',40,-1,-1,0),
('goods_receipt','received_at','datetime2',-2,-1,3,0),
('goods_receipt','idempotency_key','varchar',100,-1,-1,0),
('goods_receipt_line','receipt_id','varchar',40,-1,-1,0),
('goods_receipt_line','line_no','int',-2,-1,-1,0),
('goods_receipt_line','order_id','varchar',40,-1,-1,0),
('goods_receipt_line','order_line_no','int',-2,-1,-1,0),
('goods_receipt_line','received_qty','int',-2,-1,-1,0),
('goods_receipt_line','unit_cost','decimal',-2,18,4,0),
('return_header','return_id','varchar',40,-1,-1,0),
('return_header','customer_id','varchar',40,-1,-1,1),
('return_header','return_location_id','varchar',40,-1,-1,0),
('return_header','return_channel','varchar',10,-1,-1,0),
('return_header','return_ts','datetime2',-2,-1,3,0),
('return_header','business_date','date',-2,-1,-1,0),
('return_header','reason_code','varchar',30,-1,-1,0),
('return_header','status','varchar',15,-1,-1,0),
('return_line','return_id','varchar',40,-1,-1,0),
('return_line','line_no','int',-2,-1,-1,0),
('return_line','original_sale_id','varchar',40,-1,-1,0),
('return_line','original_sale_line_no','int',-2,-1,-1,0),
('return_line','quantity','int',-2,-1,-1,0),
('return_line','refund_ex_tax','decimal',-2,18,2,0),
('return_line','tax_refund','decimal',-2,18,2,0),
('return_line','refund_total','decimal',-2,18,2,0),
('return_line','disposition','varchar',15,-1,-1,0),
('return_line','points_reversed','bigint',-2,-1,-1,0),
('return_line','revision','int',-2,-1,-1,0),
('inventory_movement','movement_id','varchar',40,-1,-1,0),
('inventory_movement','location_id','varchar',40,-1,-1,0),
('inventory_movement','product_id','varchar',40,-1,-1,0),
('inventory_movement','movement_seq','bigint',-2,-1,-1,0),
('inventory_movement','effective_ts','datetime2',-2,-1,3,0),
('inventory_movement','movement_type','varchar',30,-1,-1,0),
('inventory_movement','signed_qty','int',-2,-1,-1,0),
('inventory_movement','unit_cost','decimal',-2,18,4,0),
('inventory_movement','sale_id','varchar',40,-1,-1,1),
('inventory_movement','sale_line_no','int',-2,-1,-1,1),
('inventory_movement','return_id','varchar',40,-1,-1,1),
('inventory_movement','return_line_no','int',-2,-1,-1,1),
('inventory_movement','receipt_id','varchar',40,-1,-1,1),
('inventory_movement','receipt_line_no','int',-2,-1,-1,1),
('inventory_movement','transfer_id','varchar',40,-1,-1,1),
('inventory_movement','adjustment_reason','varchar',100,-1,-1,1),
('inventory_movement','created_at','datetime2',-2,-1,3,0),
('physical_count','count_id','varchar',40,-1,-1,0),
('physical_count','line_no','int',-2,-1,-1,0),
('physical_count','location_id','varchar',40,-1,-1,0),
('physical_count','product_id','varchar',40,-1,-1,0),
('physical_count','count_ts','datetime2',-2,-1,3,0),
('physical_count','cutoff_movement_seq','bigint',-2,-1,-1,0),
('physical_count','physical_qty','int',-2,-1,-1,0),
('physical_count','count_version','int',-2,-1,-1,0),
('physical_count','observed_by','varchar',60,-1,-1,0),
('loyalty_ledger','loyalty_entry_id','varchar',40,-1,-1,0),
('loyalty_ledger','membership_id','varchar',40,-1,-1,0),
('loyalty_ledger','entry_type','varchar',15,-1,-1,0),
('loyalty_ledger','points_delta','bigint',-2,-1,-1,0),
('loyalty_ledger','sale_id','varchar',40,-1,-1,1),
('loyalty_ledger','sale_line_no','int',-2,-1,-1,1),
('loyalty_ledger','return_id','varchar',40,-1,-1,1),
('loyalty_ledger','return_line_no','int',-2,-1,-1,1),
('loyalty_ledger','rule_version','int',-2,-1,-1,0),
('loyalty_ledger','posted_at','datetime2',-2,-1,3,0),
('event_outbox','event_id','varchar',80,-1,-1,0),
('event_outbox','sale_id','varchar',40,-1,-1,0),
('event_outbox','sale_line_no','int',-2,-1,-1,0),
('event_outbox','event_type','varchar',30,-1,-1,0),
('event_outbox','schema_version','int',-2,-1,-1,0),
('event_outbox','payload_json','nvarchar',-1,-1,-1,0),
('event_outbox','occurred_at','datetime2',-2,-1,3,0),
('event_outbox','published_at','datetime2',-2,-1,3,1),
('event_outbox','publish_attempts','int',-2,-1,-1,0);
IF EXISTS (
 SELECT 1 FROM @expected e
 LEFT JOIN sys.tables t ON t.name=e.table_name AND t.schema_id=SCHEMA_ID(N'dbo') AND t.is_ms_shipped=0
 LEFT JOIN sys.columns c ON c.object_id=t.object_id AND c.name=e.column_name
 LEFT JOIN sys.types ty ON ty.user_type_id=c.user_type_id
 WHERE c.column_id IS NULL OR ty.name<>e.type_name OR c.is_nullable<>e.is_nullable
 OR (e.max_length<>-2 AND c.max_length<>e.max_length)
 OR (e.precision_value<>-1 AND c.precision<>e.precision_value)
 OR (e.scale_value<>-1 AND c.scale<>e.scale_value)
) THROW 51000,'Source column/type/nullability verification failed.',1;
IF (SELECT COUNT(*) FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0)<>21
 THROW 51000,'Expected exactly 21 source dbo tables.',1;
IF (SELECT COUNT(*) FROM sys.columns c JOIN sys.tables t ON t.object_id=c.object_id
 WHERE t.schema_id=SCHEMA_ID(N'dbo') AND t.is_ms_shipped=0)<>(SELECT COUNT(*) FROM @expected)
 THROW 51000,'Unexpected source columns.',1;
IF (SELECT COUNT(*) FROM sys.key_constraints WHERE type='PK' AND parent_object_id IN
 (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0))<>21
 THROW 51000,'A source table is missing its primary key.',1;
IF EXISTS (SELECT 1 FROM sys.foreign_keys WHERE parent_object_id IN
 (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0) AND (is_disabled=1 OR is_not_trusted=1))
 THROW 51000,'A source FK is disabled or untrusted.',1;
IF EXISTS (SELECT 1 FROM sys.check_constraints WHERE parent_object_id IN
 (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0) AND (is_disabled=1 OR is_not_trusted=1))
 THROW 51000,'A source check is disabled or untrusted.',1;
IF (SELECT COUNT(*) FROM sys.foreign_keys WHERE parent_object_id IN (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0))<>36 THROW 51000,'Foreign-key count mismatch.',1;
IF (SELECT COUNT(*) FROM sys.check_constraints WHERE parent_object_id IN (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0))<>43 THROW 51000,'Check-constraint count mismatch.',1;
SELECT t.name AS source_table, COUNT(c.column_id) AS column_count,
 MAX(CONVERT(int,t.is_tracked_by_cdc)) AS cdc_enabled
 FROM sys.tables t JOIN sys.columns c ON c.object_id=t.object_id
 WHERE t.schema_id=SCHEMA_ID(N'dbo') AND t.is_ms_shipped=0 GROUP BY t.name ORDER BY t.name;
SELECT
 (SELECT COUNT(*) FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0) AS source_tables,
 (SELECT COUNT(*) FROM sys.foreign_keys WHERE parent_object_id IN (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0)) AS foreign_keys,
 (SELECT COUNT(*) FROM sys.check_constraints WHERE parent_object_id IN (SELECT object_id FROM sys.tables WHERE schema_id=SCHEMA_ID(N'dbo') AND is_ms_shipped=0)) AS check_constraints;
PRINT 'Source schema verification passed.';
GO
