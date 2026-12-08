SELECT json_extract(raw_payload, '$.record_kind') AS record_kind,
       json_extract(raw_payload, '$.raw_payload.location_id') AS location_id,
       json_extract(raw_payload, '$.raw_payload.product_id') AS product_id,
       json_extract(raw_payload, '$.raw_payload.on_hand_qty') AS on_hand_qty,
       json_extract(raw_payload, '$.raw_payload.__$operation') AS operation_code,
       json_extract(raw_payload, '$.raw_payload.__$start_lsn') AS start_lsn
FROM bronze.inventory_balance_cdc
WHERE json_extract(raw_payload, '$.record_kind') = 'CHANGE'
ORDER BY start_lsn, location_id, product_id, operation_code
LIMIT 20;
