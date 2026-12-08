SELECT _source_type AS source,
       json_extract(raw_payload, '$.sale_id') AS sale_id,
       json_extract(raw_payload, '$.line_no') AS line_no,
       json_extract(raw_payload, '$.source_context.product.product_name') AS product_name,
       json_extract(raw_payload, '$.source_context.selling_location.location_name') AS location,
       json_extract(raw_payload, '$.source_context.customer.full_name') AS customer,
       json_extract(raw_payload, '$.quantity') AS quantity,
       json_extract(raw_payload, '$.total_amount') AS total_inr
FROM (
    SELECT _source_type, raw_payload FROM bronze.store_sale_lines
    UNION ALL
    SELECT _source_type, raw_payload FROM bronze.online_sale_events
)
ORDER BY sale_id, line_no
LIMIT 20;


