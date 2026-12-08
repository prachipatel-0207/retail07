-- Query installed logical Gold views; no ingestion rerun is required.
SELECT * FROM retail_dev.gold.mart_sales_lines LIMIT 20;

SELECT * FROM retail_dev.gold.mart_return_lines LIMIT 20;

SELECT * FROM retail_dev.gold.sales_daily LIMIT 20;

SELECT * FROM retail_dev.gold.kpi_basket_size LIMIT 20;

SELECT * FROM retail_dev.gold.kpi_same_store_sales_growth LIMIT 20;

SELECT * FROM retail_dev.gold.mart_inventory_daily LIMIT 20;

SELECT * FROM retail_dev.gold.kpi_sell_through_rate LIMIT 20;

SELECT * FROM retail_dev.gold.kpi_shrinkage_pct LIMIT 20;

SELECT * FROM retail_dev.gold.kpi_promotion_effectiveness LIMIT 20;

SELECT * FROM retail_dev.gold.mart_inventory_current LIMIT 20;

SELECT * FROM retail_dev.gold.gold_retail_kpi_daily LIMIT 20;

SELECT * FROM retail_dev.gold.data_quality_overview LIMIT 20;

SELECT * FROM retail_dev.gold.data_quality_by_rule LIMIT 20;

SELECT * FROM retail_dev.gold.publication_status LIMIT 20;
