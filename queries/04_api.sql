SELECT _source_system AS source,
       COALESCE(json_extract(raw_payload, '$.capture_mode'), 'LIVE_HTTP_RESPONSE') AS capture_mode,
       COALESCE(json_extract(raw_payload, '$.http_status'),
                json_extract(raw_payload, '$.original_capture.validation.http_status')) AS http_status,
       json_extract(raw_payload, '$.original_capture.barcode') AS cached_barcode,
       json_extract(raw_payload, '$.url') AS request_url
FROM bronze.api_product_responses
LIMIT 10;
