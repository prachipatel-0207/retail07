SELECT 'batch' AS source, COUNT(*) AS raw_records FROM bronze.store_sale_lines
UNION ALL SELECT 'stream', COUNT(*) FROM bronze.online_sale_events
UNION ALL SELECT 'api_products', COUNT(*) FROM bronze.api_product_responses
UNION ALL SELECT 'api_loyalty_pages', COUNT(*) FROM bronze.api_customer_membership
UNION ALL SELECT 'cdc_balance_snapshot_and_changes', COUNT(*) FROM bronze.inventory_balance_cdc
UNION ALL SELECT 'cdc_movements_snapshot_and_changes', COUNT(*) FROM bronze.inventory_movement_cdc;
