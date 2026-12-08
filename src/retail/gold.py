"""Silver-only reporting views and explicit PS-07 KPI definitions."""

import re


def definitions(silver="retail_dev.silver", gold="retail_dev.gold", dialect="spark"):
    if not all(re.fullmatch(r"[a-z][a-z0-9_.]*", n) for n in (silver, gold)):
        raise ValueError("Invalid SQL namespace")
    age = (
        "unix_timestamp(current_timestamp())-unix_timestamp(published_at)"
        if dialect == "spark"
        else "cast(strftime('%s','now') as integer)-cast(strftime('%s',published_at) as integer)"
    )
    count_day = (
        "to_date(from_utc_timestamp(c.count_ts,'Asia/Kolkata'))"
        if dialect == "spark"
        else "date(c.count_ts,'+330 minutes')"
    )
    control = silver.rsplit(".", 1)[0] + ".silver_control" if "." in silver else "silver_control"
    count_key = (
        "cast(date_format(from_utc_timestamp(c.count_ts,'Asia/Kolkata'),'yyyyMMdd') as int)"
        if dialect == "spark"
        else "cast(strftime('%Y%m%d',c.count_ts,'+330 minutes') as integer)"
    )
    v = {}
    v[
        "mart_sales_lines"
    ] = f"""SELECT s.sale_line_sk,s.sale_id,s.line_no,s.business_date,s.date_sk,s.sale_ts,
      s.product_id,p.product_name,p.brand,p.category,s.selling_location_id,st.location_name AS selling_location_name,st.region,
      s.fulfillment_location_id,fl.location_name AS fulfillment_location_name,fl.location_type AS fulfillment_location_type,
      ch.channel_code,s.customer_sk,c.loyalty_tier,s.promotion_sk,s.promotion_id,s.promotion_rule_version,
      pr.promotion_name,s.quantity,s.unit_price,s.gross_amount,s.discount_amount,s.net_amount_ex_tax,s.tax_amount,s.total_amount,
      s.unit_cost_at_sale,s.currency,'INR' cost_currency,s.points_earned,
      CASE WHEN s.unit_cost_at_sale IS NOT NULL THEN s.quantity*s.unit_cost_at_sale END AS cost_of_goods,
      CASE WHEN s.unit_cost_at_sale IS NOT NULL AND s.currency='INR' THEN s.net_amount_ex_tax-s.quantity*s.unit_cost_at_sale END AS gross_margin_ex_tax,
      s.source_ingest_id
      FROM {silver}.fact_sales s JOIN {silver}.dim_product p ON p.product_sk=s.product_sk
      JOIN {silver}.dim_store st ON st.store_sk=s.selling_store_sk JOIN {silver}.dim_store fl ON fl.store_sk=s.fulfillment_store_sk
      JOIN {silver}.dim_channel ch ON ch.channel_sk=s.channel_sk JOIN {silver}.dim_customer c ON c.customer_sk=s.customer_sk
      JOIN {silver}.dim_promotion pr ON pr.promotion_sk=s.promotion_sk"""
    v[
        "mart_return_lines"
    ] = f"""SELECT r.return_line_sk,r.return_id,r.line_no,r.return_ts,r.date_sk,d.calendar_date AS business_date,
      r.original_sale_line_sk,s.sale_id AS original_sale_id,s.business_date AS original_sale_date,s.product_id,p.product_name,p.category,
      s.selling_location_id,st.location_name AS original_selling_location_name,ch.channel_code AS original_channel_code,
      rc.channel_code AS return_channel_code,r.return_store_sk,rs.location_id AS return_location_id,
      s.promotion_sk,s.promotion_id,s.promotion_rule_version,s.currency,r.quantity,r.refund_ex_tax,r.tax_refund,r.refund_total,
      r.disposition,r.points_reversed,r.source_ingest_id
      FROM {silver}.fact_returns r JOIN {silver}.fact_sales s ON s.sale_line_sk=r.original_sale_line_sk
      JOIN {silver}.dim_product p ON p.product_sk=r.product_sk JOIN {silver}.dim_date d ON d.date_sk=r.date_sk
      JOIN {silver}.dim_store st ON st.store_sk=s.selling_store_sk JOIN {silver}.dim_store rs ON rs.store_sk=r.return_store_sk
      JOIN {silver}.dim_channel ch ON ch.channel_sk=s.channel_sk JOIN {silver}.dim_channel rc ON rc.channel_sk=r.channel_sk"""
    v["sales_daily"] = f"""WITH a AS (
      SELECT business_date,date_sk,selling_location_id,channel_code,currency,sum(quantity) units_sold,count(DISTINCT sale_id) baskets,
        sum(gross_amount) gross_sales,sum(discount_amount) discounts,sum(net_amount_ex_tax) sales_ex_tax,0 returned_units,0 refunds_ex_tax
      FROM {gold}.mart_sales_lines GROUP BY business_date,date_sk,selling_location_id,channel_code,currency
      UNION ALL
      SELECT business_date,date_sk,selling_location_id,original_channel_code,currency,0,0,0,0,0,sum(quantity),sum(refund_ex_tax)
      FROM {gold}.mart_return_lines GROUP BY business_date,date_sk,selling_location_id,original_channel_code,currency)
      SELECT business_date,date_sk,selling_location_id,channel_code,currency,sum(units_sold) units_sold,sum(baskets) baskets,
        sum(gross_sales) gross_sales,sum(discounts) discounts,sum(sales_ex_tax) sales_ex_tax,sum(returned_units) returned_units,
        sum(refunds_ex_tax) refunds_ex_tax,sum(sales_ex_tax)-sum(refunds_ex_tax) net_sales_ex_tax
      FROM a GROUP BY business_date,date_sk,selling_location_id,channel_code,currency"""
    v[
        "kpi_basket_size"
    ] = f"""WITH b AS (SELECT business_date,date_sk,selling_location_id,channel_code,currency,sale_id,
      sum(quantity) units,sum(net_amount_ex_tax) basket_sales,count(DISTINCT product_id) distinct_skus
      FROM {gold}.mart_sales_lines GROUP BY business_date,date_sk,selling_location_id,channel_code,currency,sale_id)
      SELECT business_date,date_sk,selling_location_id,channel_code,currency,count(*) basket_count,sum(units) units_sold,
      1.0*sum(units)/count(*) average_basket_units,1.0*sum(basket_sales)/count(*) average_basket_value_ex_tax,
      1.0*sum(distinct_skus)/count(*) average_distinct_skus FROM b GROUP BY business_date,date_sk,selling_location_id,channel_code,currency"""
    v[
        "kpi_same_store_sales_growth"
    ] = f"""SELECT c.business_date,c.date_sk,c.selling_location_id,c.currency,c.net_sales_ex_tax,
      pd.calendar_date prior_year_date,p.net_sales_ex_tax prior_year_net_sales_ex_tax,
      CASE WHEN pd.date_sk IS NOT NULL AND date(st.open_date)<=date(pd.calendar_date)
        AND (st.close_date IS NULL OR date(st.close_date)>=date(c.business_date)) AND p.net_sales_ex_tax>0
        THEN 100.0*(c.net_sales_ex_tax-p.net_sales_ex_tax)/p.net_sales_ex_tax END AS same_store_sales_growth_pct,
      CASE WHEN pd.date_sk IS NULL THEN 'NO_PRIOR_CALENDAR_DATE'
        WHEN date(st.open_date)>date(pd.calendar_date) OR (st.close_date IS NOT NULL AND date(st.close_date)<date(c.business_date)) THEN 'STORE_NOT_COMPARABLE'
        WHEN st.location_id IS NULL OR st.open_date IS NULL THEN 'MISSING_STORE_PROFILE'
        WHEN p.date_sk IS NULL THEN 'NO_PRIOR_SALES_OBSERVATION'
        WHEN p.net_sales_ex_tax<=0 THEN 'NONPOSITIVE_PRIOR_SALES' ELSE 'AVAILABLE' END AS comparison_status
      FROM {gold}.sales_daily c JOIN {silver}.dim_date cd ON cd.date_sk=c.date_sk
      LEFT JOIN {silver}.dim_date pd ON pd.date_sk=(cd.year-1)*10000+cd.month*100+cd.day
      LEFT JOIN {silver}.dim_store st ON st.location_id=c.selling_location_id AND st.is_current=true
      LEFT JOIN {gold}.sales_daily p ON p.selling_location_id=c.selling_location_id AND p.date_sk=pd.date_sk AND p.currency=c.currency AND p.channel_code='STORE'
      WHERE c.channel_code='STORE'"""
    v[
        "mart_inventory_daily"
    ] = f"""WITH m AS (SELECT location_id,product_id,date_sk,sum(signed_qty) net_movement_units,
      sum(CASE WHEN signed_qty>0 THEN signed_qty ELSE 0 END) stock_additions_units,
      sum(CASE WHEN movement_type='SALE_ISSUE' THEN -signed_qty ELSE 0 END) sales_issue_units
      FROM {silver}.inventory_movements GROUP BY location_id,product_id,date_sk),
      s AS (SELECT fulfillment_location_id location_id,product_id,date_sk,sum(quantity) accepted_sales_units
      FROM {silver}.fact_sales GROUP BY fulfillment_location_id,product_id,date_sk)
      SELECT i.location_id,st.location_name,st.location_type,st.region,i.product_id,p.product_name,p.category,i.date_sk,d.calendar_date business_date,
      i.on_hand_qty closing_stock_units,i.on_hand_qty-coalesce(m.net_movement_units,0) opening_stock_units,
      coalesce(m.stock_additions_units,0) stock_additions_units,coalesce(m.sales_issue_units,0) sales_issue_units,
      coalesce(s.accepted_sales_units,0) accepted_sales_units,
      i.on_hand_qty-coalesce(m.net_movement_units,0)+coalesce(m.stock_additions_units,0) available_stock_units,
      i.unit_cost,i.inventory_value,'INR' valuation_currency,i.count_id,i.book_qty_at_count,i.physical_qty,i.variance_qty,
      CASE WHEN coalesce(m.sales_issue_units,0)=coalesce(s.accepted_sales_units,0) THEN 'MATCHED' ELSE 'SALES_INCOMPLETE_OR_MISMATCHED' END sales_inventory_status
      FROM {silver}.fact_inventory i JOIN {silver}.dim_store st ON st.store_sk=i.store_sk
      JOIN {silver}.dim_product p ON p.product_sk=i.product_sk JOIN {silver}.dim_date d ON d.date_sk=i.date_sk
      LEFT JOIN m ON m.location_id=i.location_id AND m.product_id=i.product_id AND m.date_sk=i.date_sk
      LEFT JOIN s ON s.location_id=i.location_id AND s.product_id=i.product_id AND s.date_sk=i.date_sk"""
    v[
        "kpi_sell_through_rate"
    ] = f"""SELECT location_id,product_id,date_sk,business_date,location_type,opening_stock_units,stock_additions_units,
      available_stock_units,accepted_sales_units,sales_issue_units,sales_inventory_status,
      CASE WHEN sales_inventory_status='MATCHED' AND available_stock_units>0 THEN 100.0*accepted_sales_units/available_stock_units END sell_through_pct,
      CASE WHEN sales_inventory_status<>'MATCHED' THEN 'SALES_INCOMPLETE_OR_MISMATCHED' WHEN available_stock_units<=0 THEN 'NO_AVAILABLE_STOCK' ELSE 'AVAILABLE' END calculation_status
      FROM {gold}.mart_inventory_daily"""
    v[
        "kpi_shrinkage_pct"
    ] = f"""WITH count_dates AS (SELECT c.*,{count_key} date_sk,{count_day} business_date FROM {silver}.inventory_counts c),
      ranked_counts AS (SELECT c.*,row_number() OVER(PARTITION BY location_id,product_id,date_sk ORDER BY count_ts DESC,count_version DESC,count_id DESC,line_no DESC) AS observation_rank FROM count_dates c),
      g AS (SELECT location_id,date_sk,business_date FROM {gold}.mart_inventory_daily GROUP BY location_id,date_sk,business_date
      UNION SELECT location_id,date_sk,business_date FROM count_dates),
      c AS (SELECT location_id,date_sk,count(*) count_observations,count(DISTINCT product_id) counted_products,sum(book_qty) counted_book_units,
        sum(CASE WHEN book_qty>physical_qty THEN book_qty-physical_qty ELSE 0 END) shortage_units,
        sum(CASE WHEN physical_qty>book_qty THEN physical_qty-book_qty ELSE 0 END) surplus_units
        FROM ranked_counts WHERE observation_rank=1 GROUP BY location_id,date_sk)
      SELECT g.location_id,g.date_sk,g.business_date,coalesce(c.count_observations,0) count_observations,coalesce(c.counted_products,0) counted_products,
      c.counted_book_units,c.shortage_units,c.surplus_units,
      CASE WHEN c.counted_book_units>0 THEN 100.0*c.shortage_units/c.counted_book_units END shrinkage_pct,
      CASE WHEN c.count_observations IS NULL THEN 'NO_PHYSICAL_COUNT' WHEN c.counted_book_units<=0 THEN 'NO_BOOK_STOCK' ELSE 'MEASURED' END measurement_status
      FROM g LEFT JOIN c ON c.location_id=g.location_id AND c.date_sk=g.date_sk"""
    v[
        "kpi_promotion_effectiveness"
    ] = f"""WITH base AS (SELECT business_date,date_sk,selling_location_id,channel_code,currency,product_id,
      sum(CASE WHEN promotion_id IS NULL THEN quantity ELSE 0 END) nonpromoted_units,
      sum(CASE WHEN promotion_id IS NULL THEN net_amount_ex_tax ELSE 0 END) nonpromoted_sales_ex_tax,
      sum(quantity) total_units FROM {gold}.mart_sales_lines GROUP BY business_date,date_sk,selling_location_id,channel_code,currency,product_id),
      p AS (SELECT business_date,date_sk,selling_location_id,channel_code,currency,product_id,promotion_id,promotion_rule_version,
      sum(quantity) promoted_units,count(DISTINCT sale_id) promoted_baskets,sum(gross_amount) gross_sales,
      sum(discount_amount) discounts,sum(net_amount_ex_tax) promoted_sales_ex_tax,
      sum(CASE WHEN unit_cost_at_sale IS NULL THEN 1 ELSE 0 END) missing_cost_lines,sum(cost_of_goods) cost_of_goods
      FROM {gold}.mart_sales_lines WHERE promotion_id IS NOT NULL
      GROUP BY business_date,date_sk,selling_location_id,channel_code,currency,product_id,promotion_id,promotion_rule_version)
      SELECT p.*,100.0*p.promoted_units/b.total_units promoted_unit_share_pct,
      1.0*p.promoted_sales_ex_tax/p.promoted_units promoted_average_unit_net_price,
      CASE WHEN b.nonpromoted_units>0 THEN 1.0*b.nonpromoted_sales_ex_tax/b.nonpromoted_units END nonpromoted_average_unit_net_price,
      CASE WHEN p.missing_cost_lines=0 AND p.currency='INR' THEN p.promoted_sales_ex_tax-p.cost_of_goods END gross_margin_ex_tax,
      CASE WHEN b.nonpromoted_units>0 THEN 'OBSERVATIONAL_COMPARISON' ELSE 'NO_NONPROMOTED_BASELINE' END comparison_status
      FROM p JOIN base b ON b.date_sk=p.date_sk AND b.selling_location_id=p.selling_location_id AND b.channel_code=p.channel_code AND b.currency=p.currency AND b.product_id=p.product_id"""
    v[
        "mart_inventory_current"
    ] = f"""SELECT i.location_id,st.location_name,st.location_type,st.region,i.product_id,p.product_name,p.category,
      i.on_hand_qty,i.reserved_qty,i.available_qty,i.unit_cost,i.on_hand_qty*i.unit_cost inventory_value,'INR' valuation_currency,
      pol.target_stock_qty,pol.reorder_fraction,pol.lead_time_minutes,pol.preferred_supplier_id,
      CASE WHEN pol.is_enabled=true AND i.available_qty<=pol.target_stock_qty*pol.reorder_fraction THEN true ELSE false END replenishment_needed,
      CASE WHEN pol.is_enabled=true AND i.available_qty<=pol.target_stock_qty*pol.reorder_fraction AND i.available_qty<pol.target_stock_qty THEN pol.target_stock_qty-i.available_qty ELSE 0 END suggested_replenishment_units,
      i.source_updated_at,i.last_movement_seq
      FROM {silver}.inventory_current i LEFT JOIN {silver}.dim_store st ON st.location_id=i.location_id AND st.is_current=true
      LEFT JOIN {silver}.dim_product p ON p.product_id=i.product_id AND p.is_current=true
      LEFT JOIN {silver}.inventory_policies pol ON pol.location_id=i.location_id AND pol.product_id=i.product_id WHERE i.is_deleted=false"""
    v["gold_retail_kpi_daily"] = f"""WITH inv AS (SELECT location_id,date_sk,business_date,
      sum(accepted_sales_units) sold_units,sum(available_stock_units) available_units,
      sum(CASE WHEN sales_inventory_status<>'MATCHED' THEN 1 ELSE 0 END) mismatched_products
      FROM {gold}.mart_inventory_daily WHERE location_type='STORE' GROUP BY location_id,date_sk,business_date)
      SELECT s.selling_location_id AS store_id,s.business_date AS date,s.currency,s.net_sales_ex_tax,s.baskets,
      ss.same_store_sales_growth_pct,ss.comparison_status AS same_store_status,b.average_basket_units,b.average_basket_value_ex_tax,
      CASE WHEN i.available_units>0 AND i.mismatched_products=0 THEN 100.0*i.sold_units/i.available_units END sell_through_pct,
      CASE WHEN i.location_id IS NULL THEN 'NO_CLOSED_INVENTORY_SNAPSHOT' WHEN i.mismatched_products>0 THEN 'SALES_INCOMPLETE_OR_MISMATCHED' WHEN i.available_units<=0 THEN 'NO_AVAILABLE_STOCK' ELSE 'AVAILABLE' END sell_through_status,
      sh.shrinkage_pct,coalesce(sh.measurement_status,'NO_PHYSICAL_COUNT') shrinkage_status
      FROM {gold}.sales_daily s LEFT JOIN {gold}.kpi_same_store_sales_growth ss ON ss.selling_location_id=s.selling_location_id AND ss.date_sk=s.date_sk AND ss.currency=s.currency
      LEFT JOIN {gold}.kpi_basket_size b ON b.selling_location_id=s.selling_location_id AND b.date_sk=s.date_sk AND b.currency=s.currency AND b.channel_code=s.channel_code
      LEFT JOIN inv i ON i.location_id=s.selling_location_id AND i.date_sk=s.date_sk
      LEFT JOIN {gold}.kpi_shrinkage_pct sh ON sh.location_id=s.selling_location_id AND sh.date_sk=s.date_sk WHERE s.channel_code='STORE'"""
    v["data_quality_overview"] = f"""WITH m AS (SELECT
      max(CASE WHEN metric='logical_records_checked' THEN metric_value END) logical_records_checked,
      max(CASE WHEN metric='qualified_records' THEN metric_value END) qualified_records,
      max(CASE WHEN metric='failed_records' THEN metric_value END) failed_records,
      max(CASE WHEN metric='source_freshness' THEN metric_value END) source_freshness_warnings_at_evaluation,
      max(CASE WHEN metric='source_freshness' THEN details END) source_freshness_details FROM {silver}.dq_metrics),
      q AS (SELECT count(*) quarantined_history_records,coalesce(sum(CASE WHEN status='PENDING' THEN 1 ELSE 0 END),0) pending_records,
      coalesce(sum(CASE WHEN status='REJECTED' THEN 1 ELSE 0 END),0) rejected_records,coalesce(sum(CASE WHEN status='REPROCESSED' THEN 1 ELSE 0 END),0) recovered_records,
      coalesce(sum(CASE WHEN reprocess_attempts>0 THEN 1 ELSE 0 END),0) retried_records,
      coalesce(sum(CASE WHEN reprocess_attempts>0 AND status='REPROCESSED' THEN 1 ELSE 0 END),0) recovered_retried_records FROM {silver}.quarantine_records)
      SELECT m.*,q.*,CASE WHEN q.retried_records>0 THEN 100.0*q.recovered_retried_records/q.retried_records END record_reprocessing_success_pct,
      'LAST_SILVER_EVALUATION' freshness_basis FROM m CROSS JOIN q"""
    v[
        "data_quality_by_rule"
    ] = f"""SELECT failed_rule,status,source_type,count(*) record_count,max(reprocess_attempts) maximum_attempts
      FROM {silver}.quarantine_records GROUP BY failed_rule,status,source_type"""
    v[
        "publication_status"
    ] = f"""SELECT source_epoch,publication_id,published_at,{age} publication_age_seconds,
      CASE WHEN {age}>90000 THEN 'STALE_PUBLICATION' ELSE 'RECENT_PUBLICATION' END publication_status FROM {control}.current WHERE slot='current'"""
    return v


def install_sqlite(db, root=None):
    """SQLite TEMP views may reference attached Silver; no data is materialized."""
    for name, sql in definitions("silver", "gold", "sqlite").items():
        sql = re.sub(r"\bgold\.([a-z_]+)\b", r"__gold_\1", sql)
        db.execute(f'CREATE TEMP VIEW "__gold_{name}" AS ' + sql)


def rewrite_local(sql):
    pattern = r"('(?:''|[^'])*'|--[^\n]*|/\*.*?\*/)|\bgold\.([a-z_]+)\b"
    return re.sub(
        pattern,
        lambda m: m.group(1) if m.group(1) is not None else "__gold_" + m.group(2),
        sql,
        flags=re.DOTALL,
    )
