SELECT s.sale_id, s.line_no, c.channel_code,
       p.product_name, st.location_name AS selling_location,
       s.quantity, s.net_amount_ex_tax, s.total_amount
FROM silver.fact_sales s
JOIN silver.dim_product p ON p.product_sk = s.product_sk
JOIN silver.dim_store st ON st.store_sk = s.selling_store_sk
JOIN silver.dim_channel c ON c.channel_sk = s.channel_sk
ORDER BY s.sale_ts DESC, s.sale_id, s.line_no
LIMIT 20;
