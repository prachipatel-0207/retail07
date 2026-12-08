"""Execute the Gold SQL against controlled, typed Silver fixtures."""

import sqlite3
import unittest

from retail.gold import definitions, install_sqlite
from retail.silver_schema import SCHEMAS


class GoldTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.execute("ATTACH DATABASE ':memory:' AS silver")
        self.db.execute("ATTACH DATABASE ':memory:' AS silver_control")
        self.db.execute(
            "CREATE TABLE silver_control.current(slot,source_epoch,publication_id,published_at)"
        )
        self.db.execute(
            "INSERT INTO silver_control.current VALUES('current','test','pub','2026-11-02T00:00:00Z')"
        )
        for table, fields in SCHEMAS.items():
            ddl = []
            for field in fields.split():
                name, typ = field.split(":")
                sqltype = (
                    "REAL"
                    if typ in {"money", "cost"}
                    else "INTEGER"
                    if typ in {"int", "long", "bool"}
                    else "TEXT"
                )
                ddl.append(f'"{name}" {sqltype}')
            self.db.execute(f"CREATE TABLE silver.{table} (" + ",".join(ddl) + ")")
        for key, day, year in (
            (20261102, "2026-11-02", 2026),
            (20251102, "2025-11-02", 2025),
            (20240229, "2024-02-29", 2024),
        ):
            self.add(
                "dim_date",
                date_sk=key,
                calendar_date=day,
                year=year,
                month=2 if year == 2024 else 11,
                day=29 if year == 2024 else 2,
            )
        self.add(
            "dim_store",
            store_sk=1,
            location_id="S1",
            location_name="Store",
            location_type="STORE",
            open_date="2020-01-01",
            is_current=1,
        )
        for key in (1, 2):
            self.add(
                "dim_product",
                product_sk=key,
                product_id=f"P{key}",
                product_name=f"Product{key}",
                is_current=1,
            )
        self.add("dim_customer", customer_sk=0, loyalty_tier="NONE")
        self.add("dim_channel", channel_sk=1, channel_code="STORE")
        self.add("dim_channel", channel_sk=2, channel_code="ONLINE")
        self.add("dim_promotion", promotion_sk=0, promotion_name="NONE")
        self.add("dim_promotion", promotion_sk=1, promotion_name="PROMO")
        self.sale(1, "OLD", 1, 20251102, "2025-11-02", 2, 100)
        self.sale(2, "A", 1, 20261102, "2026-11-02", 2, 100, promo=1)
        self.sale(3, "A", 2, 20261102, "2026-11-02", 1, 50)
        self.sale(4, "B", 1, 20261102, "2026-11-02", 1, 40)
        self.add(
            "fact_returns",
            return_line_sk=1,
            return_id="R1",
            line_no=1,
            original_sale_line_sk=4,
            product_sk=1,
            return_store_sk=1,
            channel_sk=1,
            date_sk=20261102,
            quantity=1,
            refund_ex_tax=40,
            tax_refund=0,
            refund_total=40,
            disposition="DAMAGED",
        )
        self.add(
            "inventory_movements",
            movement_id="M1",
            location_id="S1",
            product_id="P1",
            date_sk=20261102,
            signed_qty=10,
            movement_type="OPENING",
        )
        self.add(
            "inventory_movements",
            movement_id="M2",
            location_id="S1",
            product_id="P1",
            date_sk=20261102,
            signed_qty=-4,
            movement_type="SALE_ISSUE",
        )
        self.add(
            "inventory_movements",
            movement_id="M3",
            location_id="S1",
            product_id="P2",
            date_sk=20261102,
            signed_qty=5,
            movement_type="OPENING",
        )
        for key, qty in ((1, 6), (2, 5)):
            self.add(
                "fact_inventory",
                inventory_snapshot_sk=key,
                location_id="S1",
                product_id=f"P{key}",
                store_sk=1,
                product_sk=key,
                date_sk=20261102,
                on_hand_qty=qty,
                unit_cost=20,
                inventory_value=qty * 20,
            )
        install_sqlite(self.db)

    def add(self, table, **row):
        self.db.execute(
            f"INSERT INTO silver.{table} ("
            + ",".join(row)
            + ") VALUES("
            + ",".join("?" for _ in row)
            + ")",
            list(row.values()),
        )

    def sale(self, key, sale, line, date, day, qty, net, promo=0, currency="INR"):
        self.add(
            "fact_sales",
            sale_line_sk=key,
            sale_id=sale,
            line_no=line,
            date_sk=date,
            business_date=day,
            product_sk=1,
            product_id="P1",
            selling_store_sk=1,
            fulfillment_store_sk=1,
            selling_location_id="S1",
            fulfillment_location_id="S1",
            channel_sk=1,
            customer_sk=0,
            promotion_sk=promo,
            promotion_id="PROMO" if promo else None,
            promotion_rule_version=1 if promo else None,
            quantity=qty,
            net_amount_ex_tax=net,
            gross_amount=net,
            discount_amount=0,
            tax_amount=0,
            total_amount=net,
            currency=currency,
            unit_cost_at_sale=20,
        )

    def rows(self, view, where=""):
        return [dict(r) for r in self.db.execute("SELECT * FROM __gold_" + view + " " + where)]

    def test_basket_grain_and_return_aggregation_do_not_fan_out(self):
        basket = self.rows("kpi_basket_size", "WHERE date_sk=20261102")[0]
        self.assertEqual(basket["basket_count"], 2)
        self.assertEqual(basket["average_basket_units"], 2)
        self.assertEqual(basket["average_basket_value_ex_tax"], 95)
        sales = self.rows("sales_daily", "WHERE date_sk=20261102")[0]
        self.assertEqual(sales["sales_ex_tax"], 190)
        self.assertEqual(sales["refunds_ex_tax"], 40)
        self.assertEqual(sales["net_sales_ex_tax"], 150)
        self.assertEqual(len(self.rows("mart_sales_lines")), 4)

    def test_comparable_growth_and_missing_or_zero_baseline(self):
        self.assertEqual(
            self.rows("kpi_same_store_sales_growth", "WHERE date_sk=20261102")[0][
                "same_store_sales_growth_pct"
            ],
            50,
        )
        self.db.execute("UPDATE silver.dim_store SET open_date='2026-01-01'")
        self.assertIsNone(
            self.rows("kpi_same_store_sales_growth", "WHERE date_sk=20261102")[0][
                "same_store_sales_growth_pct"
            ]
        )
        self.db.execute("UPDATE silver.dim_store SET open_date='2020-01-01'")
        self.db.execute("UPDATE silver.fact_sales SET net_amount_ex_tax=0 WHERE date_sk=20251102")
        self.assertEqual(
            self.rows("kpi_same_store_sales_growth", "WHERE date_sk=20261102")[0][
                "comparison_status"
            ],
            "NONPOSITIVE_PRIOR_SALES",
        )

    def test_leap_day_without_comparable_calendar_day_is_null(self):
        self.sale(5, "LEAP", 1, 20240229, "2024-02-29", 1, 10)
        self.assertEqual(
            self.rows("kpi_same_store_sales_growth", "WHERE date_sk=20240229")[0][
                "comparison_status"
            ],
            "NO_PRIOR_CALENDAR_DATE",
        )

    def test_sell_through_first_opening_and_weighted_summary(self):
        self.assertEqual(
            self.rows("kpi_sell_through_rate", "WHERE product_id='P1'")[0]["sell_through_pct"], 40
        )
        summary = self.rows("gold_retail_kpi_daily", "WHERE date='2026-11-02'")[0]
        self.assertAlmostEqual(summary["sell_through_pct"], 100 * 4 / 15)
        self.db.execute(
            "UPDATE silver.inventory_movements SET signed_qty=-3 WHERE movement_type='SALE_ISSUE'"
        )
        self.assertIsNone(
            self.rows("kpi_sell_through_rate", "WHERE product_id='P1'")[0]["sell_through_pct"]
        )

    def test_shrinkage_requires_count_and_uses_latest_count_without_surplus_netting(self):
        self.assertIsNone(self.rows("kpi_shrinkage_pct")[0]["shrinkage_pct"])
        for count, product, physical, book, when in (
            ("OLD", "P1", 2, 6, "2026-11-02T09:00:00Z"),
            ("NEW", "P1", 5, 6, "2026-11-02T10:00:00Z"),
            ("P2", "P2", 7, 5, "2026-11-02T10:00:00Z"),
        ):
            self.add(
                "inventory_counts",
                count_id=count,
                line_no=1,
                count_version=1,
                location_id="S1",
                product_id=product,
                count_ts=when,
                book_qty=book,
                physical_qty=physical,
            )
        result = self.rows("kpi_shrinkage_pct")[0]
        self.assertEqual(result["shortage_units"], 1)
        self.assertEqual(result["surplus_units"], 2)
        self.assertAlmostEqual(result["shrinkage_pct"], 100 / 11)

    def test_currency_groups_and_missing_cost_do_not_invent_margin(self):
        self.sale(5, "USD", 1, 20261102, "2026-11-02", 1, 99, currency="USD")
        self.assertEqual(len(self.rows("sales_daily", "WHERE date_sk=20261102")), 2)
        self.assertIsNone(
            self.rows("mart_sales_lines", "WHERE sale_id='USD'")[0]["gross_margin_ex_tax"]
        )
        self.db.execute(
            "UPDATE silver.fact_sales SET unit_cost_at_sale=NULL WHERE promotion_id IS NOT NULL"
        )
        self.assertIsNone(self.rows("kpi_promotion_effectiveness")[0]["gross_margin_ex_tax"])

    def test_count_business_day_does_not_require_a_sales_calendar_row(self):
        self.add(
            "inventory_counts",
            count_id="NIGHT",
            line_no=1,
            count_version=1,
            location_id="S1",
            product_id="P1",
            count_ts="2026-11-02T20:00:00Z",
            book_qty=10,
            physical_qty=9,
        )
        row = self.rows("kpi_shrinkage_pct", "WHERE business_date='2026-11-03'")[0]
        self.assertEqual(row["shrinkage_pct"], 10)

    def test_empty_quarantine_has_zero_counts_and_no_invented_recovery_rate(self):
        row = self.rows("data_quality_overview")[0]
        self.assertEqual(row["pending_records"], 0)
        self.assertEqual(row["recovered_records"], 0)
        self.assertIsNone(row["record_reprocessing_success_pct"])

    def test_local_gold_rewrite_preserves_literals_and_comments(self):
        from retail.gold import rewrite_local

        sql = "SELECT 'gold.mart_sales_lines' AS label FROM gold.mart_sales_lines -- gold.literal"
        changed = rewrite_local(sql)
        self.assertIn("'gold.mart_sales_lines'", changed)
        self.assertIn("FROM __gold_mart_sales_lines", changed)
        self.assertIn("-- gold.literal", changed)

    def test_all_views_resolve_and_only_depend_on_silver_or_gold(self):
        for name, sql in definitions().items():
            self.assertNotIn(".bronze.", sql)
            self.rows(name)
        self.assertEqual(
            self.rows("kpi_promotion_effectiveness")[0]["comparison_status"],
            "OBSERVATIONAL_COMPARISON",
        )
