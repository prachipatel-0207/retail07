-- Run in Databricks against retail_dev. Starting a SQL warehouse also uses credit.
SELECT 'api_product_responses' AS source_table, COUNT(*) AS raw_rows
FROM retail_dev.bronze.api_product_responses
UNION ALL
SELECT 'api_customer_membership', COUNT(*) FROM retail_dev.bronze.api_customer_membership
UNION ALL
SELECT 'store_sale_lines', COUNT(*) FROM retail_dev.bronze.store_sale_lines
UNION ALL
SELECT 'inventory_balance_cdc', COUNT(*) FROM retail_dev.bronze.inventory_balance_cdc
UNION ALL
SELECT 'inventory_movement_cdc', COUNT(*) FROM retail_dev.bronze.inventory_movement_cdc
UNION ALL
SELECT 'online_sale_events', COUNT(*) FROM retail_dev.bronze.online_sale_events;

SELECT get_json_object(raw_payload, '$.record_kind') AS record_kind,
       get_json_object(raw_payload, '$.raw_payload.__$operation') AS operation,
       COUNT(*) AS raw_rows
FROM retail_dev.bronze.inventory_balance_cdc
GROUP BY 1, 2
ORDER BY 1, 2;

SELECT _source_type, _topic, _partition, _offset, raw_payload
FROM retail_dev.bronze.online_sale_events
ORDER BY _partition, _offset
LIMIT 10;

-- Direct business columns (retained raw_payload and all ingestion metadata remain available).
SELECT sale_id,line_no,product_id,product_name,customer_id,quantity,total_amount,
       selling_location_name,fulfillment_location_name,_ingested_at,_file_path
FROM retail_dev.bronze.store_sale_lines ORDER BY _ingested_at DESC LIMIT 20;
SELECT sale_id,line_no,product_id,quantity,_topic,_partition,_offset
FROM retail_dev.bronze.online_sale_events ORDER BY _ingested_at DESC LIMIT 20;
SELECT location_id,product_id,on_hand_qty,operation,start_lsn,seqval,record_kind
FROM retail_dev.bronze.inventory_balance_cdc ORDER BY _ingested_at DESC LIMIT 20;
SELECT sale_id,sale_line_no,movement_id,signed_qty,operation,start_lsn
FROM retail_dev.bronze.inventory_movement_cdc WHERE sale_id IS NOT NULL LIMIT 20;
SELECT barcode,product_name,brand,http_status,capture_mode FROM retail_dev.bronze.api_product_responses LIMIT 20;
SELECT customer_id,full_name,membership_id,tier,points_balance,_ingest_id,_child_index
FROM retail_dev.bronze.api_customer_membership_rows LIMIT 20;
-- Compare a Silver sale directly with both raw sales feeds.
SELECT s.sale_id,s.line_no,s.quantity,b.quantity AS bronze_quantity,b._file_path
FROM retail_dev.silver.fact_sales s
JOIN retail_dev.bronze.store_sale_lines b ON b.sale_id=s.sale_id AND try_cast(b.line_no AS INT)=s.line_no
LIMIT 20;
