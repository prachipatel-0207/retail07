"""Deterministic reference and initial stock generation, without cloud calls."""

import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from retail.delivery import publish
from retail.validation import ContractError, validate_record, validate_seed


def generate(config_path, output, catalog_path=None):
    config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    validate_record("config", config)
    rng = random.Random(config["seed"])
    start = datetime.fromisoformat(config["start_at"].replace("Z", "+00:00"))
    now = start.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    end = (start + timedelta(days=30)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    catalog_hash = None
    if catalog_path:
        content = Path(catalog_path).read_bytes()
        catalog_hash = hashlib.sha256(content).hexdigest()
        catalog = [
            json.loads(line) for line in content.decode("utf-8").splitlines() if line.strip()
        ]
        for item in catalog:
            validate_record("catalog", item)
        catalog.sort(key=lambda row: row["barcode"])
        if not catalog:
            raise ContractError("Catalog has no accepted products")
    else:
        catalog = [
            {
                "barcode": None,
                "product_name": f"Synthetic grocery {i + 1:04}",
                "brand": "DEMO",
                "category": "SYNTHETIC",
            }
            for i in range(config["synthetic_product_count"])
        ]
    products = []
    for i, item in enumerate(catalog, 1):
        cost = Decimal(rng.randint(1000, 20000)) / 100
        token = item["barcode"] if item["barcode"] is not None else f"SYN-{i:06}"
        products.append(
            {
                "product_id": f"P-{token}",
                "sku": f"SKU-{token}",
                "barcode": item["barcode"],
                "product_name": item["product_name"],
                "brand": item["brand"],
                "category": item["category"],
                "unit_of_measure": "EA",
                "list_price": f"{(cost * Decimal('1.50')).quantize(Decimal('0.01')):.2f}",
                "unit_cost": f"{cost:.4f}",
                "currency": "INR",
                "is_active": True,
                "updated_at": now,
            }
        )
    locations = []
    for kind, count, prefix in [
        ("STORE", config["store_count"], "STR"),
        ("WAREHOUSE", config["warehouse_count"], "WH"),
    ]:
        for i in range(1, count + 1):
            identifier = f"{prefix}-{i:03}"
            locations.append(
                {
                    "location_id": identifier,
                    "location_code": identifier,
                    "location_name": f"Demo {kind.lower()} {i}",
                    "location_type": kind,
                    "region": "DEMO-REGION",
                    "time_zone": "Asia/Kolkata",
                    "open_date": "2024-01-01",
                    "close_date": None,
                    "is_active": True,
                    "updated_at": now,
                }
            )
    customers, memberships = [], []
    for i in range(1, config["customer_count"] + 1):
        customer_id = f"C-{i:06}"
        customers.append(
            {
                "customer_id": customer_id,
                "full_name": f"Synthetic customer {i}",
                "email": f"customer{i}@example.invalid",
                "registered_at": now,
                "is_active": True,
                "updated_at": now,
            }
        )
        if i % 2 == 0:
            memberships.append(
                {
                    "membership_id": f"M-{i:06}",
                    "customer_id": customer_id,
                    "enrolled_at": now,
                    "tier": "BRONZE",
                    "tier_effective_at": now,
                    "points_balance": 0,
                    "updated_at": now,
                }
            )
    promotions, eligibility = [], []
    for i in range(1, 4):
        promotion_id = f"PROMO-{i:03}"
        promotions.append(
            {
                "promotion_id": promotion_id,
                "rule_version": 1,
                "promotion_name": f"Demo promotion {i}",
                "promotion_type": "PERCENT_OFF",
                "discount_pct": f"{i * 5:.2f}",
                "valid_from": now,
                "valid_to": end,
                "eligible_channel": "ALL",
                "minimum_line_gross": "0.00",
                "maximum_line_discount": None,
                "status": "ACTIVE",
                "updated_at": now,
            }
        )
        for product in products[i - 1 :: 3]:
            eligibility.append(
                {
                    "promotion_id": promotion_id,
                    "rule_version": 1,
                    "product_id": product["product_id"],
                }
            )
    balances, policies = [], []
    for location in locations:
        for product in products:
            key = {"location_id": location["location_id"], "product_id": product["product_id"]}
            balances.append(
                {
                    **key,
                    "on_hand_qty": config["target_stock_qty"],
                    "reserved_qty": 0,
                    "unit_cost": product["unit_cost"],
                    "last_movement_seq": 0,
                    "updated_at": now,
                }
            )
            policies.append(
                {
                    **key,
                    "target_stock_qty": config["target_stock_qty"],
                    "reorder_fraction": config["reorder_fraction"],
                    "lead_time_minutes": config["lead_time_minutes"],
                    "preferred_supplier_id": "SUP-001",
                    "is_enabled": True,
                    "updated_at": now,
                }
            )
    data = {
        "products": products,
        "locations": locations,
        "customers": customers,
        "memberships": memberships,
        "promotions": promotions,
        "promotion_products": eligibility,
        "inventory_balances": balances,
        "inventory_policies": policies,
        "suppliers": [
            {"supplier_id": "SUP-001", "supplier_name": "Synthetic supplier", "is_active": True}
        ],
    }
    validate_seed(data)
    return publish(
        output,
        data,
        {
            "kind": "SOURCE_REFERENCE_SEED",
            "config": config,
            "product_origin": "CACHED_OPEN_FOOD_FACTS" if catalog_path else "SYNTHETIC",
            "catalog_sha256": catalog_hash,
            "live_api_calls": 0,
            "price_cost_origin": "SYNTHETIC_INR",
            "row_version": "Assigned by SQL Server at load time",
            "stock_note": "Bootstrap baseline; SQL movements/CDC are not implemented in this increment",
        },
    )
