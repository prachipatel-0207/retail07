-- Unity Catalog cloud queries. Use an existing query surface; do not start extra compute.
SELECT * FROM retail_dev.silver_control.current;
SELECT publication_id,status,recorded_at FROM retail_dev.silver_control.publication_runs ORDER BY recorded_at DESC;
SELECT channel_sk,COUNT(*) AS sale_lines,SUM(total_amount) AS total FROM retail_dev.silver.fact_sales GROUP BY channel_sk;
SELECT product_id,product_sk,category,effective_from_utc,effective_to_utc,is_current FROM retail_dev.silver.dim_product ORDER BY product_id,effective_from_utc LIMIT 30;
SELECT failed_rule,status,COUNT(*) AS records,MAX(reprocess_attempts) AS attempts FROM retail_dev.silver.quarantine_records GROUP BY failed_rule,status;
SELECT quarantine_id,candidate_payload,failure_reason FROM retail_dev.silver.quarantine_records WHERE status='PENDING' LIMIT 10;
SELECT location_id,product_id,on_hand_qty,available_qty,last_movement_seq FROM retail_dev.silver.inventory_current LIMIT 20;
SELECT operation,COUNT(*) AS images FROM retail_dev.silver.inventory_history GROUP BY operation;
SELECT * FROM retail_dev.silver.dq_metrics ORDER BY metric;
-- All documented column names and data types:
SELECT table_name,column_name,data_type FROM retail_dev.information_schema.columns WHERE table_schema='silver' ORDER BY table_name,ordinal_position;
-- Inspect the current publication-to-storage mapping after job completion:
-- Storage IDs may be reused; inspect their mapping rather than assuming global ID equals storage ID:
SELECT m.* FROM retail_dev.silver_control.publication_tables m JOIN retail_dev.silver_control.current p ON p.publication_id=m.publication_id;
-- Readable multi-product basket lines with dimension descriptions:
SELECT s.sale_id,s.line_no,c.channel_code,p.product_name,
       selling.location_name AS sold_by,fulfillment.location_name AS stock_from,
       s.quantity,s.unit_price,s.discount_amount,s.total_amount,s.points_earned
FROM retail_dev.silver.fact_sales s
JOIN retail_dev.silver.dim_product p ON p.product_sk=s.product_sk
JOIN retail_dev.silver.dim_channel c ON c.channel_sk=s.channel_sk
JOIN retail_dev.silver.dim_store selling ON selling.store_sk=s.selling_store_sk
JOIN retail_dev.silver.dim_store fulfillment ON fulfillment.store_sk=s.fulfillment_store_sk
ORDER BY s.sale_ts,s.sale_id,s.line_no;
