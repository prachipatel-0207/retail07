"""Install and validate Silver-only Gold views on existing Databricks compute."""

import json
import re
import uuid
from datetime import datetime, timezone

from retail.gold import definitions
from retail.validation import ContractError


def publish(spark, args):
    from pyspark.dbutils import DBUtils

    catalog = args.catalog
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog):
        raise ContractError("Invalid catalog identifier")
    build = "gold_build_" + uuid.uuid4().hex[:12]
    silver, stage = catalog + ".silver", catalog + "." + build
    current = spark.table(catalog + ".silver_control.current").where("slot='current'").collect()
    if len(current) != 1 or current[0].source_epoch != args.source_epoch:
        raise ContractError(
            "Gold requires one published Silver dataset from the configured source epoch"
        )
    source = current[0].publication_id
    spark.sql(f"CREATE SCHEMA {stage}")
    views = definitions(silver, stage)
    for name, sql in views.items():
        spark.sql(f"CREATE VIEW {stage}.{name} AS " + sql)
    # All definitions compile before exposing public aliases.
    for name in views:
        spark.table(stage + "." + name).limit(0).collect()
    checks = {}

    def check(name, sql):
        if spark.sql(sql).first()[0]:
            raise ContractError("Gold validation failed: " + name)
        checks[name] = "PASS"

    check(
        "sales_mart_no_row_loss_or_fanout",
        f"SELECT abs((SELECT count(*) FROM {stage}.mart_sales_lines)-(SELECT count(*) FROM {silver}.fact_sales))",
    )
    check(
        "returns_mart_no_row_loss_or_fanout",
        f"SELECT abs((SELECT count(*) FROM {stage}.mart_return_lines)-(SELECT count(*) FROM {silver}.fact_returns))",
    )
    check(
        "inventory_mart_no_row_loss_or_fanout",
        f"SELECT abs((SELECT count(*) FROM {stage}.mart_inventory_daily)-(SELECT count(*) FROM {silver}.fact_inventory))",
    )
    check(
        "sales_revenue_reconciles_by_currency",
        f"SELECT count(*) FROM (SELECT currency,sum(net_amount_ex_tax) amount FROM {stage}.mart_sales_lines GROUP BY currency) g FULL OUTER JOIN (SELECT currency,sum(net_amount_ex_tax) amount FROM {silver}.fact_sales GROUP BY currency) s ON s.currency=g.currency WHERE g.currency IS NULL OR s.currency IS NULL OR abs(g.amount-s.amount)>0.001",
    )
    check(
        "sales_line_key_unique",
        f"SELECT count(*) FROM (SELECT sale_line_sk FROM {stage}.mart_sales_lines GROUP BY sale_line_sk HAVING count(*)>1)",
    )
    check(
        "inventory_daily_key_unique",
        f"SELECT count(*) FROM (SELECT location_id,product_id,date_sk FROM {stage}.mart_inventory_daily GROUP BY location_id,product_id,date_sk HAVING count(*)>1)",
    )
    check(
        "sell_through_bounds",
        f"SELECT count(*) FROM {stage}.kpi_sell_through_rate WHERE sell_through_pct<0 OR sell_through_pct>100.000001",
    )
    check(
        "unreconciled_sell_through_is_unavailable",
        f"SELECT count(*) FROM {stage}.kpi_sell_through_rate WHERE sales_inventory_status<>'MATCHED' AND sell_through_pct IS NOT NULL",
    )
    check(
        "unmeasured_shrinkage_is_unavailable",
        f"SELECT count(*) FROM {stage}.kpi_shrinkage_pct WHERE measurement_status<>'MEASURED' AND shrinkage_pct IS NOT NULL",
    )
    check(
        "shrinkage_bounds",
        f"SELECT count(*) FROM {stage}.kpi_shrinkage_pct WHERE shrinkage_pct<0 OR shrinkage_pct>100.000001",
    )
    check(
        "growth_requires_comparable_baseline",
        f"SELECT count(*) FROM {stage}.kpi_same_store_sales_growth WHERE comparison_status<>'AVAILABLE' AND same_store_sales_growth_pct IS NOT NULL",
    )
    check(
        "positive_basket_denominators",
        f"SELECT count(*) FROM {stage}.kpi_basket_size WHERE basket_count<=0 OR average_basket_units<=0",
    )
    report = {
        "installed_at": datetime.now(timezone.utc).isoformat(),
        "source_epoch": args.source_epoch,
        "silver_publication_id": source,
        "silver_published_at": str(current[0].published_at),
        "build_schema": build,
        "logical_views": True,
        "checks": checks,
        "views": {},
    }
    for name in views:
        frame = spark.table(stage + "." + name)
        report["views"][name] = {"rows": frame.count(), "columns": frame.columns}
    report["samples"] = {
        name: [r.asDict() for r in spark.table(stage + "." + name).limit(5).collect()]
        for name in (
            "gold_retail_kpi_daily",
            "kpi_basket_size",
            "kpi_same_store_sales_growth",
            "kpi_shrinkage_pct",
            "data_quality_overview",
            "publication_status",
        )
    }
    if spark.table(catalog + ".silver_control.current").first().publication_id != source:
        raise ContractError(
            "Silver publication changed during Gold deployment; public aliases were not changed"
        )
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")
    for name in views:
        spark.sql(f"CREATE OR REPLACE VIEW {catalog}.gold.{name} AS SELECT * FROM {stage}.{name}")
    report["status"] = "PASS"
    report["refresh"] = "Views follow the current Silver publication; no recurring Gold compute job"
    DBUtils(spark).fs.put(
        args.checkpoint_root.rstrip("/") + f"/{catalog}/reports/gold.json",
        json.dumps(report, default=str, indent=2),
        overwrite=True,
    )
    print(json.dumps(report, default=str))
    return report
