-- Source schema v1: 21 operational tables from the reviewed data dictionary.
-- DDL is transactional. Re-running this exact migration is a no-op.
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
 IF OBJECT_ID(N'deployment.schema_migrations', N'U') IS NOT NULL
 BEGIN
   IF EXISTS (SELECT 1 FROM deployment.schema_migrations WHERE version = N'001_source_schema')
   BEGIN
     COMMIT;
     PRINT '001_source_schema already applied. Run verification to check current objects.';
     RETURN;
   END;
 END;
 IF EXISTS (SELECT 1 FROM sys.tables WHERE schema_id = SCHEMA_ID(N'dbo'))
     THROW 51000, 'Refusing to apply the initial schema over existing dbo tables.', 1;
 IF SCHEMA_ID(N'deployment') IS NULL EXEC(N'CREATE SCHEMA deployment AUTHORIZATION dbo');
 IF OBJECT_ID(N'deployment.schema_migrations', N'U') IS NULL
 BEGIN
   CREATE TABLE deployment.schema_migrations (
      version varchar(80) NOT NULL CONSTRAINT PK_schema_migrations PRIMARY KEY,
      applied_at datetime2(3) NOT NULL CONSTRAINT DF_schema_migrations_applied DEFAULT SYSUTCDATETIME(),
      description nvarchar(400) NOT NULL
   );
 END;
 -- One internal retailer product.
 CREATE TABLE dbo.[product] (
    [product_id] VARCHAR(40) NOT NULL,
    [sku] VARCHAR(40) NOT NULL,
    [barcode] VARCHAR(32) NULL,
    [product_name] NVARCHAR(250) NOT NULL,
    [brand] NVARCHAR(120) NULL,
    [category] NVARCHAR(120) NOT NULL,
    [unit_of_measure] VARCHAR(10) NOT NULL,
    [list_price] DECIMAL(18,2) NOT NULL,
    [unit_cost] DECIMAL(18,4) NOT NULL,
    [currency] CHAR(3) NOT NULL,
    [is_active] BIT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_product] PRIMARY KEY CLUSTERED ([product_id])
 );
 -- One physical store or warehouse.
 CREATE TABLE dbo.[location] (
    [location_id] VARCHAR(40) NOT NULL,
    [location_code] VARCHAR(30) NOT NULL,
    [location_name] NVARCHAR(150) NOT NULL,
    [location_type] VARCHAR(15) NOT NULL,
    [region] NVARCHAR(80) NOT NULL,
    [time_zone] VARCHAR(80) NOT NULL,
    [open_date] DATE NOT NULL,
    [close_date] DATE NULL,
    [is_active] BIT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_location] PRIMARY KEY CLUSTERED ([location_id])
 );
 -- One synthetic customer.
 CREATE TABLE dbo.[customer] (
    [customer_id] VARCHAR(40) NOT NULL,
    [full_name] NVARCHAR(150) NOT NULL,
    [email] NVARCHAR(250) NULL,
    [registered_at] DATETIME2(3) NOT NULL,
    [is_active] BIT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_customer] PRIMARY KEY CLUSTERED ([customer_id])
 );
 -- One membership per enrolled customer.
 CREATE TABLE dbo.[loyalty_membership] (
    [membership_id] VARCHAR(40) NOT NULL,
    [customer_id] VARCHAR(40) NOT NULL,
    [enrolled_at] DATETIME2(3) NOT NULL,
    [tier] VARCHAR(15) NOT NULL,
    [tier_effective_at] DATETIME2(3) NOT NULL,
    [points_balance] BIGINT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_loyalty_membership] PRIMARY KEY CLUSTERED ([membership_id])
 );
 -- One prospective promotion rule version.
 CREATE TABLE dbo.[promotion] (
    [promotion_id] VARCHAR(40) NOT NULL,
    [rule_version] INT NOT NULL,
    [promotion_name] NVARCHAR(150) NOT NULL,
    [promotion_type] VARCHAR(20) NOT NULL,
    [discount_pct] DECIMAL(5,2) NOT NULL,
    [valid_from] DATETIME2(3) NOT NULL,
    [valid_to] DATETIME2(3) NOT NULL,
    [eligible_channel] VARCHAR(10) NOT NULL,
    [minimum_line_gross] DECIMAL(18,2) NOT NULL,
    [maximum_line_discount] DECIMAL(18,2) NULL,
    [status] VARCHAR(15) NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_promotion] PRIMARY KEY CLUSTERED ([promotion_id], [rule_version])
 );
 -- One product eligible for one promotion version.
 CREATE TABLE dbo.[promotion_product] (
    [promotion_id] VARCHAR(40) NOT NULL,
    [rule_version] INT NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    CONSTRAINT [PK_promotion_product] PRIMARY KEY CLUSTERED ([promotion_id], [rule_version], [product_id])
 );
 -- One completed purchase/basket.
 CREATE TABLE dbo.[sale_header] (
    [sale_id] VARCHAR(40) NOT NULL,
    [receipt_number] VARCHAR(50) NOT NULL,
    [channel] VARCHAR(10) NOT NULL,
    [selling_location_id] VARCHAR(40) NOT NULL,
    [customer_id] VARCHAR(40) NULL,
    [sale_ts] DATETIME2(3) NOT NULL,
    [business_date] DATE NOT NULL,
    [currency] CHAR(3) NOT NULL,
    [status] VARCHAR(15) NOT NULL,
    [line_count] INT NOT NULL,
    [created_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_sale_header] PRIMARY KEY CLUSTERED ([sale_id])
 );
 -- One commercial line in a completed purchase.
 CREATE TABLE dbo.[sale_line] (
    [sale_id] VARCHAR(40) NOT NULL,
    [line_no] INT NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [fulfillment_location_id] VARCHAR(40) NOT NULL,
    [quantity] INT NOT NULL,
    [unit_price] DECIMAL(18,2) NOT NULL,
    [promotion_id] VARCHAR(40) NULL,
    [promotion_rule_version] INT NULL,
    [gross_amount] DECIMAL(18,2) NOT NULL,
    [discount_amount] DECIMAL(18,2) NOT NULL,
    [net_amount_ex_tax] DECIMAL(18,2) NOT NULL,
    [tax_amount] DECIMAL(18,2) NOT NULL,
    [total_amount] DECIMAL(18,2) NOT NULL,
    [points_earned] BIGINT NOT NULL,
    [revision] INT NOT NULL,
    CONSTRAINT [PK_sale_line] PRIMARY KEY CLUSTERED ([sale_id], [line_no])
 );
 -- One current stock balance per location and product; CDC ENABLED.
 CREATE TABLE dbo.[inventory_balance] (
    [location_id] VARCHAR(40) NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [on_hand_qty] INT NOT NULL,
    [reserved_qty] INT NOT NULL,
    [unit_cost] DECIMAL(18,4) NOT NULL,
    [last_movement_seq] BIGINT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    [row_version] ROWVERSION NOT NULL,
    CONSTRAINT [PK_inventory_balance] PRIMARY KEY CLUSTERED ([location_id], [product_id])
 );
 -- One replenishment policy per location and product.
 CREATE TABLE dbo.[inventory_policy] (
    [location_id] VARCHAR(40) NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [target_stock_qty] INT NOT NULL,
    [reorder_fraction] DECIMAL(5,4) NOT NULL,
    [lead_time_minutes] INT NOT NULL,
    [preferred_supplier_id] VARCHAR(40) NOT NULL,
    [is_enabled] BIT NOT NULL,
    [updated_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_inventory_policy] PRIMARY KEY CLUSTERED ([location_id], [product_id])
 );
 -- One synthetic supplier; replenishes stores and warehouses directly in v1.
 CREATE TABLE dbo.[supplier] (
    [supplier_id] VARCHAR(40) NOT NULL,
    [supplier_name] NVARCHAR(150) NOT NULL,
    [is_active] BIT NOT NULL,
    CONSTRAINT [PK_supplier] PRIMARY KEY CLUSTERED ([supplier_id])
 );
 -- One source replenishment order header.
 CREATE TABLE dbo.[replenishment_order] (
    [order_id] VARCHAR(40) NOT NULL,
    [supplier_id] VARCHAR(40) NOT NULL,
    [destination_location_id] VARCHAR(40) NOT NULL,
    [created_at] DATETIME2(3) NOT NULL,
    [expected_at] DATETIME2(3) NOT NULL,
    [status] VARCHAR(20) NOT NULL,
    [idempotency_key] VARCHAR(100) NOT NULL,
    CONSTRAINT [PK_replenishment_order] PRIMARY KEY CLUSTERED ([order_id])
 );
 -- One ordered product in an order.
 CREATE TABLE dbo.[replenishment_order_line] (
    [order_id] VARCHAR(40) NOT NULL,
    [line_no] INT NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [ordered_qty] INT NOT NULL,
    [received_qty] INT NOT NULL,
    [cancelled_qty] INT NOT NULL,
    [unit_cost] DECIMAL(18,4) NOT NULL,
    CONSTRAINT [PK_replenishment_order_line] PRIMARY KEY CLUSTERED ([order_id], [line_no])
 );
 -- One committed supplier receipt.
 CREATE TABLE dbo.[goods_receipt] (
    [receipt_id] VARCHAR(40) NOT NULL,
    [order_id] VARCHAR(40) NOT NULL,
    [received_at] DATETIME2(3) NOT NULL,
    [idempotency_key] VARCHAR(100) NOT NULL,
    CONSTRAINT [PK_goods_receipt] PRIMARY KEY CLUSTERED ([receipt_id])
 );
 -- One received product/order-line portion.
 CREATE TABLE dbo.[goods_receipt_line] (
    [receipt_id] VARCHAR(40) NOT NULL,
    [line_no] INT NOT NULL,
    [order_id] VARCHAR(40) NOT NULL,
    [order_line_no] INT NOT NULL,
    [received_qty] INT NOT NULL,
    [unit_cost] DECIMAL(18,4) NOT NULL,
    CONSTRAINT [PK_goods_receipt_line] PRIMARY KEY CLUSTERED ([receipt_id], [line_no])
 );
 -- One accepted return transaction.
 CREATE TABLE dbo.[return_header] (
    [return_id] VARCHAR(40) NOT NULL,
    [customer_id] VARCHAR(40) NULL,
    [return_location_id] VARCHAR(40) NOT NULL,
    [return_channel] VARCHAR(10) NOT NULL,
    [return_ts] DATETIME2(3) NOT NULL,
    [business_date] DATE NOT NULL,
    [reason_code] VARCHAR(30) NOT NULL,
    [status] VARCHAR(15) NOT NULL,
    CONSTRAINT [PK_return_header] PRIMARY KEY CLUSTERED ([return_id])
 );
 -- One returned portion of an original sale line.
 CREATE TABLE dbo.[return_line] (
    [return_id] VARCHAR(40) NOT NULL,
    [line_no] INT NOT NULL,
    [original_sale_id] VARCHAR(40) NOT NULL,
    [original_sale_line_no] INT NOT NULL,
    [quantity] INT NOT NULL,
    [refund_ex_tax] DECIMAL(18,2) NOT NULL,
    [tax_refund] DECIMAL(18,2) NOT NULL,
    [refund_total] DECIMAL(18,2) NOT NULL,
    [disposition] VARCHAR(15) NOT NULL,
    [points_reversed] BIGINT NOT NULL,
    [revision] INT NOT NULL,
    CONSTRAINT [PK_return_line] PRIMARY KEY CLUSTERED ([return_id], [line_no])
 );
 -- One immutable book-stock movement; CDC ENABLED.
 CREATE TABLE dbo.[inventory_movement] (
    [movement_id] VARCHAR(40) NOT NULL,
    [location_id] VARCHAR(40) NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [movement_seq] BIGINT NOT NULL,
    [effective_ts] DATETIME2(3) NOT NULL,
    [movement_type] VARCHAR(30) NOT NULL,
    [signed_qty] INT NOT NULL,
    [unit_cost] DECIMAL(18,4) NOT NULL,
    [sale_id] VARCHAR(40) NULL,
    [sale_line_no] INT NULL,
    [return_id] VARCHAR(40) NULL,
    [return_line_no] INT NULL,
    [receipt_id] VARCHAR(40) NULL,
    [receipt_line_no] INT NULL,
    [transfer_id] VARCHAR(40) NULL,
    [adjustment_reason] VARCHAR(100) NULL,
    [created_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_inventory_movement] PRIMARY KEY CLUSTERED ([movement_id])
 );
 -- One observation for a product/location at a quiet cutoff.
 CREATE TABLE dbo.[physical_count] (
    [count_id] VARCHAR(40) NOT NULL,
    [line_no] INT NOT NULL,
    [location_id] VARCHAR(40) NOT NULL,
    [product_id] VARCHAR(40) NOT NULL,
    [count_ts] DATETIME2(3) NOT NULL,
    [cutoff_movement_seq] BIGINT NOT NULL,
    [physical_qty] INT NOT NULL,
    [count_version] INT NOT NULL,
    [observed_by] VARCHAR(60) NOT NULL,
    CONSTRAINT [PK_physical_count] PRIMARY KEY CLUSTERED ([count_id], [line_no])
 );
 -- One immutable earned/reversal points posting.
 CREATE TABLE dbo.[loyalty_ledger] (
    [loyalty_entry_id] VARCHAR(40) NOT NULL,
    [membership_id] VARCHAR(40) NOT NULL,
    [entry_type] VARCHAR(15) NOT NULL,
    [points_delta] BIGINT NOT NULL,
    [sale_id] VARCHAR(40) NULL,
    [sale_line_no] INT NULL,
    [return_id] VARCHAR(40) NULL,
    [return_line_no] INT NULL,
    [rule_version] INT NOT NULL,
    [posted_at] DATETIME2(3) NOT NULL,
    CONSTRAINT [PK_loyalty_ledger] PRIMARY KEY CLUSTERED ([loyalty_entry_id])
 );
 -- One durable online sale-line event.
 CREATE TABLE dbo.[event_outbox] (
    [event_id] VARCHAR(80) NOT NULL,
    [sale_id] VARCHAR(40) NOT NULL,
    [sale_line_no] INT NOT NULL,
    [event_type] VARCHAR(30) NOT NULL,
    [schema_version] INT NOT NULL,
    [payload_json] NVARCHAR(MAX) NOT NULL,
    [occurred_at] DATETIME2(3) NOT NULL,
    [published_at] DATETIME2(3) NULL,
    [publish_attempts] INT NOT NULL,
    CONSTRAINT [PK_event_outbox] PRIMARY KEY CLUSTERED ([event_id])
 );
 ALTER TABLE dbo.[product] ADD CONSTRAINT [UQ_product_sku] UNIQUE ([sku]);
 ALTER TABLE dbo.[location] ADD CONSTRAINT [UQ_location_location_code] UNIQUE ([location_code]);
 ALTER TABLE dbo.[loyalty_membership] ADD CONSTRAINT [UQ_loyalty_membership_customer_id] UNIQUE ([customer_id]);
 ALTER TABLE dbo.[sale_header] ADD CONSTRAINT [UQ_sale_header_receipt_number] UNIQUE ([receipt_number]);
 ALTER TABLE dbo.[replenishment_order] ADD CONSTRAINT [UQ_replenishment_order_idempotency_key] UNIQUE ([idempotency_key]);
 ALTER TABLE dbo.[goods_receipt] ADD CONSTRAINT [UQ_goods_receipt_idempotency_key] UNIQUE ([idempotency_key]);
 ALTER TABLE dbo.[goods_receipt] ADD CONSTRAINT [UQ_goods_receipt_receipt_id_order_id] UNIQUE ([receipt_id], [order_id]);
 ALTER TABLE dbo.[inventory_movement] ADD CONSTRAINT [UQ_inventory_movement_location_id_product_id_movement_seq] UNIQUE ([location_id], [product_id], [movement_seq]);
 ALTER TABLE dbo.[physical_count] ADD CONSTRAINT [UQ_physical_count_count_id_location_id_product_id] UNIQUE ([count_id], [location_id], [product_id]);
 CREATE UNIQUE INDEX UX_product_barcode ON dbo.product(barcode) WHERE barcode IS NOT NULL;
 CREATE UNIQUE INDEX UX_loyalty_earn ON dbo.loyalty_ledger(membership_id,sale_id,sale_line_no)
     WHERE entry_type = 'EARN';
 CREATE UNIQUE INDEX UX_loyalty_reversal ON dbo.loyalty_ledger(membership_id,return_id,return_line_no)
     WHERE entry_type = 'REVERSAL';
 ALTER TABLE dbo.[loyalty_membership] WITH CHECK ADD CONSTRAINT [FK_loyalty_membership_customer_id] FOREIGN KEY ([customer_id]) REFERENCES dbo.[customer] ([customer_id]);
 ALTER TABLE dbo.[promotion_product] WITH CHECK ADD CONSTRAINT [FK_promotion_product_promotion_id_rule_version] FOREIGN KEY ([promotion_id], [rule_version]) REFERENCES dbo.[promotion] ([promotion_id], [rule_version]);
 ALTER TABLE dbo.[promotion_product] WITH CHECK ADD CONSTRAINT [FK_promotion_product_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[sale_header] WITH CHECK ADD CONSTRAINT [FK_sale_header_selling_location_id] FOREIGN KEY ([selling_location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[sale_header] WITH CHECK ADD CONSTRAINT [FK_sale_header_customer_id] FOREIGN KEY ([customer_id]) REFERENCES dbo.[customer] ([customer_id]);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [FK_sale_line_sale_id] FOREIGN KEY ([sale_id]) REFERENCES dbo.[sale_header] ([sale_id]);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [FK_sale_line_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [FK_sale_line_fulfillment_location_id] FOREIGN KEY ([fulfillment_location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [FK_sale_line_promotion_id_promotion_rule_version] FOREIGN KEY ([promotion_id], [promotion_rule_version]) REFERENCES dbo.[promotion] ([promotion_id], [rule_version]);
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [FK_inventory_balance_location_id] FOREIGN KEY ([location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [FK_inventory_balance_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[inventory_policy] WITH CHECK ADD CONSTRAINT [FK_inventory_policy_location_id] FOREIGN KEY ([location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[inventory_policy] WITH CHECK ADD CONSTRAINT [FK_inventory_policy_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [FK_inventory_movement_location_id] FOREIGN KEY ([location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [FK_inventory_movement_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[physical_count] WITH CHECK ADD CONSTRAINT [FK_physical_count_location_id] FOREIGN KEY ([location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[physical_count] WITH CHECK ADD CONSTRAINT [FK_physical_count_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[inventory_policy] WITH CHECK ADD CONSTRAINT [FK_inventory_policy_preferred_supplier_id] FOREIGN KEY ([preferred_supplier_id]) REFERENCES dbo.[supplier] ([supplier_id]);
 ALTER TABLE dbo.[replenishment_order] WITH CHECK ADD CONSTRAINT [FK_replenishment_order_supplier_id] FOREIGN KEY ([supplier_id]) REFERENCES dbo.[supplier] ([supplier_id]);
 ALTER TABLE dbo.[replenishment_order] WITH CHECK ADD CONSTRAINT [FK_replenishment_order_destination_location_id] FOREIGN KEY ([destination_location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[replenishment_order_line] WITH CHECK ADD CONSTRAINT [FK_replenishment_order_line_order_id] FOREIGN KEY ([order_id]) REFERENCES dbo.[replenishment_order] ([order_id]);
 ALTER TABLE dbo.[replenishment_order_line] WITH CHECK ADD CONSTRAINT [FK_replenishment_order_line_product_id] FOREIGN KEY ([product_id]) REFERENCES dbo.[product] ([product_id]);
 ALTER TABLE dbo.[goods_receipt] WITH CHECK ADD CONSTRAINT [FK_goods_receipt_order_id] FOREIGN KEY ([order_id]) REFERENCES dbo.[replenishment_order] ([order_id]);
 ALTER TABLE dbo.[goods_receipt_line] WITH CHECK ADD CONSTRAINT [FK_goods_receipt_line_receipt_order] FOREIGN KEY ([receipt_id], [order_id]) REFERENCES dbo.[goods_receipt] ([receipt_id], [order_id]);
 ALTER TABLE dbo.[goods_receipt_line] WITH CHECK ADD CONSTRAINT [FK_goods_receipt_line_order_id_order_line_no] FOREIGN KEY ([order_id], [order_line_no]) REFERENCES dbo.[replenishment_order_line] ([order_id], [line_no]);
 ALTER TABLE dbo.[return_header] WITH CHECK ADD CONSTRAINT [FK_return_header_customer_id] FOREIGN KEY ([customer_id]) REFERENCES dbo.[customer] ([customer_id]);
 ALTER TABLE dbo.[return_header] WITH CHECK ADD CONSTRAINT [FK_return_header_return_location_id] FOREIGN KEY ([return_location_id]) REFERENCES dbo.[location] ([location_id]);
 ALTER TABLE dbo.[return_line] WITH CHECK ADD CONSTRAINT [FK_return_line_return_id] FOREIGN KEY ([return_id]) REFERENCES dbo.[return_header] ([return_id]);
 ALTER TABLE dbo.[return_line] WITH CHECK ADD CONSTRAINT [FK_return_line_original_sale_id_original_sale_line_no] FOREIGN KEY ([original_sale_id], [original_sale_line_no]) REFERENCES dbo.[sale_line] ([sale_id], [line_no]);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [FK_inventory_movement_sale_id_sale_line_no] FOREIGN KEY ([sale_id], [sale_line_no]) REFERENCES dbo.[sale_line] ([sale_id], [line_no]);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [FK_inventory_movement_return_id_return_line_no] FOREIGN KEY ([return_id], [return_line_no]) REFERENCES dbo.[return_line] ([return_id], [line_no]);
 ALTER TABLE dbo.[loyalty_ledger] WITH CHECK ADD CONSTRAINT [FK_loyalty_ledger_sale_id_sale_line_no] FOREIGN KEY ([sale_id], [sale_line_no]) REFERENCES dbo.[sale_line] ([sale_id], [line_no]);
 ALTER TABLE dbo.[loyalty_ledger] WITH CHECK ADD CONSTRAINT [FK_loyalty_ledger_return_id_return_line_no] FOREIGN KEY ([return_id], [return_line_no]) REFERENCES dbo.[return_line] ([return_id], [line_no]);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [FK_inventory_movement_receipt_id_receipt_line_no] FOREIGN KEY ([receipt_id], [receipt_line_no]) REFERENCES dbo.[goods_receipt_line] ([receipt_id], [line_no]);
 ALTER TABLE dbo.[loyalty_ledger] WITH CHECK ADD CONSTRAINT [FK_loyalty_ledger_membership_id] FOREIGN KEY ([membership_id]) REFERENCES dbo.[loyalty_membership] ([membership_id]);
 ALTER TABLE dbo.[event_outbox] WITH CHECK ADD CONSTRAINT [FK_event_outbox_sale_id_sale_line_no] FOREIGN KEY ([sale_id], [sale_line_no]) REFERENCES dbo.[sale_line] ([sale_id], [line_no]);
 ALTER TABLE dbo.[product] WITH CHECK ADD CONSTRAINT [CK_product_price_cost] CHECK (list_price > 0 AND unit_cost > 0);
 ALTER TABLE dbo.[product] WITH CHECK ADD CONSTRAINT [CK_product_currency_uom] CHECK (currency = 'INR' AND unit_of_measure = 'EA');
 ALTER TABLE dbo.[product] WITH CHECK ADD CONSTRAINT [CK_product_identity] CHECK (LEN(LTRIM(RTRIM(product_id))) > 0 AND LEN(LTRIM(RTRIM(sku))) > 0 AND LEN(LTRIM(RTRIM(product_name))) > 0);
 ALTER TABLE dbo.[product] WITH CHECK ADD CONSTRAINT [CK_product_barcode] CHECK (barcode IS NULL OR (LEN(barcode) IN (8,12,13,14) AND barcode COLLATE Latin1_General_100_BIN2 NOT LIKE '%[^0-9]%'));
 ALTER TABLE dbo.[location] WITH CHECK ADD CONSTRAINT [CK_location_type] CHECK (location_type IN ('STORE','WAREHOUSE'));
 ALTER TABLE dbo.[location] WITH CHECK ADD CONSTRAINT [CK_location_dates] CHECK (close_date IS NULL OR close_date >= open_date);
 ALTER TABLE dbo.[loyalty_membership] WITH CHECK ADD CONSTRAINT [CK_loyalty_membership_tier] CHECK (tier IN ('BRONZE','SILVER','GOLD'));
 ALTER TABLE dbo.[loyalty_membership] WITH CHECK ADD CONSTRAINT [CK_loyalty_membership_balance] CHECK (points_balance >= 0);
 ALTER TABLE dbo.[loyalty_membership] WITH CHECK ADD CONSTRAINT [CK_loyalty_membership_dates] CHECK (tier_effective_at >= enrolled_at);
 ALTER TABLE dbo.[promotion] WITH CHECK ADD CONSTRAINT [CK_promotion_version] CHECK (rule_version > 0);
 ALTER TABLE dbo.[promotion] WITH CHECK ADD CONSTRAINT [CK_promotion_pct] CHECK (discount_pct BETWEEN 0 AND 100);
 ALTER TABLE dbo.[promotion] WITH CHECK ADD CONSTRAINT [CK_promotion_validity] CHECK (valid_to > valid_from);
 ALTER TABLE dbo.[promotion] WITH CHECK ADD CONSTRAINT [CK_promotion_rules] CHECK (promotion_type = 'PERCENT_OFF' AND eligible_channel IN ('STORE','ONLINE','ALL') AND status IN ('ACTIVE','INACTIVE'));
 ALTER TABLE dbo.[promotion] WITH CHECK ADD CONSTRAINT [CK_promotion_amounts] CHECK (minimum_line_gross >= 0 AND (maximum_line_discount IS NULL OR maximum_line_discount >= 0));
 ALTER TABLE dbo.[sale_header] WITH CHECK ADD CONSTRAINT [CK_sale_header_channel_status] CHECK (channel IN ('STORE','ONLINE') AND status = 'COMPLETED' AND currency = 'INR');
 ALTER TABLE dbo.[sale_header] WITH CHECK ADD CONSTRAINT [CK_sale_header_line_count] CHECK (line_count > 0);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [CK_sale_line_quantity_revision] CHECK (line_no > 0 AND quantity > 0 AND revision > 0 AND points_earned >= 0);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [CK_sale_line_amounts] CHECK (unit_price >= 0 AND discount_amount >= 0 AND tax_amount >= 0 AND discount_amount <= gross_amount);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [CK_sale_line_equations] CHECK (gross_amount = quantity * unit_price AND net_amount_ex_tax = gross_amount - discount_amount AND total_amount = net_amount_ex_tax + tax_amount);
 ALTER TABLE dbo.[sale_line] WITH CHECK ADD CONSTRAINT [CK_sale_line_promotion_pair] CHECK ((promotion_id IS NULL AND promotion_rule_version IS NULL AND discount_amount = 0) OR (promotion_id IS NOT NULL AND promotion_rule_version IS NOT NULL));
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [CK_inventory_balance_stock] CHECK (on_hand_qty >= 0 AND reserved_qty >= 0 AND reserved_qty <= on_hand_qty);
 ALTER TABLE dbo.[inventory_balance] WITH CHECK ADD CONSTRAINT [CK_inventory_balance_cost_seq] CHECK (unit_cost > 0 AND last_movement_seq >= 0);
 ALTER TABLE dbo.[inventory_policy] WITH CHECK ADD CONSTRAINT [CK_inventory_policy_rules] CHECK (target_stock_qty > 0 AND reorder_fraction BETWEEN 0 AND 1 AND lead_time_minutes > 0);
 ALTER TABLE dbo.[replenishment_order] WITH CHECK ADD CONSTRAINT [CK_replenishment_order_status] CHECK (status IN ('OPEN','PART_RECEIVED','RECEIVED','CANCELLED'));
 ALTER TABLE dbo.[replenishment_order] WITH CHECK ADD CONSTRAINT [CK_replenishment_order_lead_time] CHECK (expected_at >= created_at);
 ALTER TABLE dbo.[replenishment_order_line] WITH CHECK ADD CONSTRAINT [CK_replenishment_order_line_quantity] CHECK (line_no > 0 AND ordered_qty > 0 AND received_qty >= 0 AND cancelled_qty >= 0 AND received_qty + cancelled_qty <= ordered_qty AND unit_cost > 0);
 ALTER TABLE dbo.[goods_receipt_line] WITH CHECK ADD CONSTRAINT [CK_goods_receipt_line_quantity] CHECK (line_no > 0 AND order_line_no > 0 AND received_qty > 0 AND unit_cost > 0);
 ALTER TABLE dbo.[return_header] WITH CHECK ADD CONSTRAINT [CK_return_header_status_channel] CHECK (status = 'ACCEPTED' AND return_channel IN ('STORE','ONLINE'));
 ALTER TABLE dbo.[return_line] WITH CHECK ADD CONSTRAINT [CK_return_line_quantity] CHECK (line_no > 0 AND original_sale_line_no > 0 AND quantity > 0 AND points_reversed >= 0 AND revision > 0);
 ALTER TABLE dbo.[return_line] WITH CHECK ADD CONSTRAINT [CK_return_line_refund] CHECK (refund_ex_tax >= 0 AND tax_refund >= 0 AND refund_total = refund_ex_tax + tax_refund);
 ALTER TABLE dbo.[return_line] WITH CHECK ADD CONSTRAINT [CK_return_line_disposition] CHECK (disposition IN ('SELLABLE','DAMAGED'));
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_quantity_seq] CHECK (movement_seq > 0 AND signed_qty <> 0 AND unit_cost > 0);
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_type] CHECK (movement_type IN ('OPENING','RECEIPT','SALE_ISSUE','SELLABLE_RETURN','TRANSFER_IN','TRANSFER_OUT','APPROVED_ADJUSTMENT'));
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_sign] CHECK ((movement_type IN ('OPENING','RECEIPT','SELLABLE_RETURN','TRANSFER_IN') AND signed_qty > 0) OR (movement_type IN ('SALE_ISSUE','TRANSFER_OUT') AND signed_qty < 0) OR movement_type = 'APPROVED_ADJUSTMENT');
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_sale_pair] CHECK ((sale_id IS NULL AND sale_line_no IS NULL) OR (sale_id IS NOT NULL AND sale_line_no IS NOT NULL));
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_return_pair] CHECK ((return_id IS NULL AND return_line_no IS NULL) OR (return_id IS NOT NULL AND return_line_no IS NOT NULL));
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_receipt_pair] CHECK ((receipt_id IS NULL AND receipt_line_no IS NULL) OR (receipt_id IS NOT NULL AND receipt_line_no IS NOT NULL));
 ALTER TABLE dbo.[inventory_movement] WITH CHECK ADD CONSTRAINT [CK_inventory_movement_origin] CHECK ((movement_type = 'SALE_ISSUE' AND sale_id IS NOT NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'SELLABLE_RETURN' AND return_id IS NOT NULL AND sale_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'RECEIPT' AND receipt_id IS NOT NULL AND sale_id IS NULL AND return_id IS NULL AND transfer_id IS NULL) OR (movement_type IN ('TRANSFER_IN','TRANSFER_OUT') AND transfer_id IS NOT NULL AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL) OR (movement_type = 'APPROVED_ADJUSTMENT' AND adjustment_reason IS NOT NULL AND LEN(LTRIM(RTRIM(adjustment_reason))) > 0 AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL) OR (movement_type = 'OPENING' AND sale_id IS NULL AND return_id IS NULL AND receipt_id IS NULL AND transfer_id IS NULL));
 ALTER TABLE dbo.[physical_count] WITH CHECK ADD CONSTRAINT [CK_physical_count_quantity] CHECK (line_no > 0 AND physical_qty >= 0 AND cutoff_movement_seq >= 0 AND count_version > 0);
 ALTER TABLE dbo.[loyalty_ledger] WITH CHECK ADD CONSTRAINT [CK_loyalty_ledger_version] CHECK (rule_version > 0);
 ALTER TABLE dbo.[loyalty_ledger] WITH CHECK ADD CONSTRAINT [CK_loyalty_ledger_origin] CHECK ((entry_type = 'EARN' AND points_delta > 0 AND sale_id IS NOT NULL AND sale_line_no IS NOT NULL AND return_id IS NULL AND return_line_no IS NULL) OR (entry_type = 'REVERSAL' AND points_delta < 0 AND return_id IS NOT NULL AND return_line_no IS NOT NULL AND sale_id IS NULL AND sale_line_no IS NULL));
 ALTER TABLE dbo.[event_outbox] WITH CHECK ADD CONSTRAINT [CK_event_outbox_payload] CHECK (ISJSON(payload_json) = 1);
 ALTER TABLE dbo.[event_outbox] WITH CHECK ADD CONSTRAINT [CK_event_outbox_type] CHECK (event_type = 'ONLINE_SALE_LINE' AND schema_version > 0 AND publish_attempts >= 0);
 CREATE INDEX IX_outbox_unpublished ON dbo.event_outbox(occurred_at,event_id) WHERE published_at IS NULL;
 CREATE INDEX IX_movement_key_time ON dbo.inventory_movement(location_id,product_id,effective_ts,movement_seq);
 CREATE INDEX IX_sale_header_date ON dbo.sale_header(channel,business_date,selling_location_id);
 CREATE INDEX IX_return_original_sale ON dbo.return_line(original_sale_id,original_sale_line_no);
 CREATE INDEX IX_replenishment_destination ON dbo.replenishment_order(destination_location_id,status,expected_at);
 CREATE INDEX IX_count_key_time ON dbo.physical_count(location_id,product_id,count_ts);
 INSERT deployment.schema_migrations(version,description)
 VALUES ('001_source_schema',N'21 operational retail tables, primary/foreign/unique/check constraints.');
 COMMIT;
 PRINT 'Created 21 operational tables and enforced source constraints.';
END TRY
BEGIN CATCH
 IF XACT_STATE() <> 0 ROLLBACK;
 THROW;
END CATCH;
GO
