SELECT date_sk, SUM(on_hand_qty) AS closing_units,
       COUNT(*) AS product_location_snapshots,
       COUNT(physical_qty) AS physical_count_observations
FROM silver.fact_inventory
GROUP BY date_sk
ORDER BY date_sk;
