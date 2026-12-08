SELECT i.location_id, i.product_id, p.product_name,
       i.on_hand_qty, i.reserved_qty, i.available_qty,
       i.last_movement_seq, i.source_lsn
FROM silver.inventory_current i
JOIN silver.dim_product p ON p.product_id = i.product_id AND p.is_current = 1
WHERE i.is_deleted = 0 AND i.on_hand_qty < 100
ORDER BY i.on_hand_qty, i.location_id, i.product_id
LIMIT 20;
