SELECT _topic AS topic,
       _offset AS message_offset,
       json_extract(raw_payload, '$.sale_ts') AS sale_time_utc,
       json_extract(raw_payload, '$.sale_id') AS sale_id,
       json_extract(raw_payload, '$.source_context.product.product_name') AS product,
       json_extract(raw_payload, '$.source_context.fulfillment_location.location_name') AS warehouse,
       json_extract(raw_payload, '$.quantity') AS quantity,
       json_extract(raw_payload, '$.total_amount') AS amount_inr
FROM bronze.online_sale_events
WHERE _topic LIKE 'pos-local-live-%'
ORDER BY _ingested_at DESC, _offset DESC
LIMIT 20;
