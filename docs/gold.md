# PS-07 Gold: reporting marts and KPI views

Gold reads only accepted Silver tables/views and Silver publication metadata. It never reads Bronze, ADLS landing files, SQL Server or Event Hubs. Views query the current successful Silver publication, so the normal flow remains generation -> upload -> Bronze -> Silver -> automatically current Gold results. There is no separate recurring Gold refresh job or materialized-view service.

## Installed views and grains

| View in retail_dev.gold | Grain / purpose |
|---|---|
| mart_sales_lines | One accepted sale line, with product/category, selling/fulfillment location, channel, loyalty tier and promotion descriptions at the referenced surrogate-key versions |
| mart_return_lines | One accepted return line; retains return location/channel and original selling location/channel |
| sales_daily | Business date + original selling location + channel + currency; sales and return-day refunds are aggregated independently before combining |
| mart_inventory_daily | Closed business day + stock location + product; closing/opening stock, additions, sales issues and accepted sales reconciliation |
| mart_inventory_current | Current nondeleted inventory location/product, names, reserved/available stock and policy-based replenishment indicators |
| kpi_same_store_sales_growth | Calendar-date year-on-year comparison, store + date + currency; offline STORE channel |
| kpi_sell_through_rate | Stock location + product + closed day, including stores and warehouses |
| kpi_shrinkage_pct | Location + physical-count business date; latest count per product/day; includes no-count statuses for inventory dates |
| kpi_basket_size | Selling location + channel + business date + currency |
| kpi_promotion_effectiveness | Promotion ID/version + product + selling location + channel + date + currency; descriptive comparison only |
| gold_retail_kpi_daily | Required store/day/currency reporting output combining the four PS-07 KPIs; online and warehouse analysis remains in the detailed marts/KPIs |
| data_quality_overview | One row with processed/failed counts, quarantine states, record-based reprocessing success and recorded freshness warnings |
| data_quality_by_rule | Rule + status + source type; no raw payload or personal contact fields |
| publication_status | Current Silver publication ID/time, query-time age and stale-publication flag |

Reporting marts exclude customer names/emails and raw payloads. Customer SK and loyalty tier support analysis without publishing contact data. Existing Unity Catalog permissions remain in force; no new consumers or broad grants are added. Consumer-group grants and identity-specific row/column policies require actual user/group/location entitlements and are a later governance step; they are not claimed implemented here.

## Exact KPI definitions

### Same-store sales growth

`sales_ex_tax` is after discounts and before tax. `net_sales_ex_tax = sales_ex_tax - accepted refunds_ex_tax`.

Refunds are assigned to their return business date and original selling location/channel, using the original sale's currency. Returns are aggregated separately, preventing a many-to-many join with sales.

For the same calendar date one year earlier:

`growth_pct = 100 * (current_net_sales_ex_tax - prior_net_sales_ex_tax) / prior_net_sales_ex_tax`.

A store must have opened on/before the prior date and not closed before the comparison date, based on its current known open/close profile. The prior calendar day and a prior sales observation must exist and prior net sales must be positive. Otherwise the percentage is NULL, with NO_PRIOR_CALENDAR_DATE, STORE_NOT_COMPARABLE, MISSING_STORE_PROFILE, NO_PRIOR_SALES_OBSERVATION or NONPOSITIVE_PRIOR_SALES. Leap day has no automatic March-1 substitution. This is daily calendar YoY, not a fiscal retail calendar or rolling 365-day comparison. Missing sales observations are not invented as zero-sales days.

### Sell-through

Use the physical fulfillment location, not the online selling location. At product/location/day grain:

- `opening_stock = Silver closing_stock - signed movements during the day`.
- `stock_additions = sum of positive movement quantities during the day`, including opening, receipts, transfers-in, sellable returns and positive adjustments.
- `available_stock = opening_stock + stock_additions`.
- `sell_through_pct = 100 * accepted gross sold units / available_stock`.

This is a gross-unit operational definition. Returned sales do not silently reduce sold units; sellable returns enter additions when physically received. The denominator must be positive. Accepted sales units must match the inventory SALE_ISSUE units for that location/product/day; otherwise the KPI is NULL with SALES_INCOMPLETE_OR_MISMATCHED. A missing daily inventory snapshot is not replaced with today's current balance. Store summaries calculate a ratio of summed units, not an average of percentages.

### Shrinkage

Use actual accepted `silver.inventory_counts`. Multiple counts of a product on one day use the latest count, with deterministic version/key tie-breaking.

`shortage_units = max(book_qty - physical_qty, 0)`; `surplus_units = max(physical_qty - book_qty, 0)`.

`shrinkage_pct = 100 * sum(shortage_units) / sum(book_qty)` for the counted products at that location/day. Surpluses are shown separately and do not erase shortages. No physical count gives NULL + NO_PHYSICAL_COUNT; zero book stock gives NULL + NO_BOOK_STOCK. A measured count matching stock gives a valid zero. Count business dates are derived from UTC count timestamps in Asia/Kolkata, even if no sales-calendar row exists for that date.

### Basket size

A basket is one `sale_id`, not one sales line. First aggregate its lines, then compute:

- `average_basket_units = total units / distinct baskets`.
- `average_basket_value_ex_tax = sales after discount before tax / baskets`, before later returns.
- `average_distinct_skus = average of each basket's distinct product count`.

Grouping includes channel and currency. Multi-product baskets are not counted multiple times.

### Promotion effectiveness

Expose promoted units/baskets, gross sales, discounts, sales ex tax, unit share, average unit net price and gross margin when source cost is known. Compare against nonpromoted sales for the same product/location/channel/day/currency. Missing baseline is explicitly NO_NONPROMOTED_BASELINE. These are observational measures, not causal promotion lift or a fabricated score. Margin is unavailable when any promoted line lacks source cost or the transaction currency differs from INR cost valuation. Monetary currencies are never summed together. Inventory/source costs are labelled INR, matching this project's source valuation; no FX conversion is implemented.

## Quality and data availability

KPIs describe accepted Silver records. Pending/rejected/quarantined data are excluded, and observed sales dates are not a completeness guarantee for a whole business day. Read the DQ and reconciliation statuses alongside business values.

`data_quality_overview.record_reprocessing_success_pct` is recovered, previously retried quarantine records divided by all previously retried quarantine records, times 100; it is record-based, not successful attempts divided by attempt count. No retries gives NULL. Source freshness is the snapshot computed at the last Silver evaluation. It is labelled LAST_SILVER_EVALUATION and does not update just because Gold is queried. `publication_status` separately measures the age of the current Silver publication at query time, flagging more than 25 hours as STALE_PUBLICATION.

Current history has no prior-year sales and no physical-count records. Therefore native growth/shrinkage may correctly be unavailable. Controlled unit fixtures cover positive growth, physical mismatches, returns, multi-line baskets, zero baselines, leap days, currency separation and incomplete stock/sales delivery. No live historical sales or counts are fabricated to make charts look populated.

## Deployment and operation

From C:\Projects\retail-platform:

```powershell
.\databricks.ps1 deploy
.\databricks.ps1 gold
.\databricks.ps1 status
.\databricks.ps1 reports
```

Deploying the package starts no compute. `gold` reserves at most one start from the existing shared daily cap and uses the existing Silver job's maintenance operation. It checks the same enabled Free Trial/spending-limit protection. No Azure services, billing settings, warehouses, schedules or paid upgrades are created.

Installation builds a uniquely named `gold_build_<id>` schema first, compiles all views and validates their grains, sales revenue by currency and KPI bounds/missing-data behavior. Only then does it create/replace public `gold` aliases. The Silver publication pointer must remain unchanged during validation. CREATE OR REPLACE is atomic per view; replacing all aliases is not a cross-view transaction. Previous build schemas are retained for inspection/rollback; no automatic schema deletion occurs. No source or Silver data is rebuilt by this operation.

After initial installation, ordinary Silver publications update Gold automatically through view dependencies. Do not schedule another Gold job every minute. Querying views still consumes existing Databricks query compute credits; reading the saved deployment report does not start a Spark job.

## Inspecting results

- `queries/databricks_gold.sql`: queries for every native Gold view.
- `queries/gold_definitions.sql`: generated reference SQL; the installer stages/validates before exposing public aliases.
- `queries/12_gold.sql`: one-statement local preview.
- `data/state/databricks/report-gold.json`: downloaded native validation/count report.
- `checkpoints/retail/dev/retail_dev/reports/gold.json`: native report in existing ADLS.

Local preview reads the currently published local Silver tables, which may differ from the cloud Silver publication:

```powershell
.\run.ps1 query -File queries/12_gold.sql
.\run.ps1 query -Sql 'SELECT * FROM gold.kpi_basket_size LIMIT 20'
```

Gold logical views have no separate aggregate Delta files in ADLS. Their definitions are Unity Catalog metadata; underlying accepted Silver Delta data stays in the existing lakehouse container. Materialized aggregate tables and performance tuning can be considered later if measured query cost justifies them.

## Verified deployment, 7 December 2026

Existing-job run 377231613300667 succeeded. The read-only verification report is `data/state/gold-verification.json`. All 14 Gold views were installed and all 12 native checks passed; all 159 local tests passed. Silver publication `pe02085f211b2487b8d0bb8e3133ff15a` and all its business hashes stayed unchanged.

Native rows: sales mart 214, return mart 0, inventory daily mart 256,128, current inventory mart 8,004, sales daily 27, basket KPI 27, same-store KPI 21, sell-through KPI 256,128, shrinkage KPI 384, promotion KPI 141, required store KPI summary 21, DQ overview 1, DQ rule groups 8 and publication status 1.

Growth has no prior-year baseline, shrinkage has no physical counts, and current-day sell-through may have no closed-day inventory snapshot. Their NULL/status outputs are intentional. The current publication is older than this Gold deployment; `publication_status` exposes that age instead of changing source timestamps.

The enabled Free Trial/spending limit On was rechecked. Exactly one automatic start was used on 7 December; no generation, Bronze/Silver rebuild, new services, payment settings or billing upgrades occurred. The installation run is finished. Future normal Silver publications update these logical views without another Gold installation run.
