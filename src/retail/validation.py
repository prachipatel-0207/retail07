"""Packaged JSON schemas plus cross-record business consistency checks."""

import json
import re
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from importlib.resources import files

from jsonschema import Draft202012Validator, FormatChecker


class ContractError(ValueError):
    """An input or delivery violates a declared contract."""


def _format_checker():
    # Explicit stdlib checks avoid silently disabling date-time validation when
    # jsonschema's optional format dependencies are absent from the runtime.
    checker = FormatChecker()

    @checker.checks("date-time", raises=ValueError)
    def valid_utc_timestamp(value):
        if not isinstance(value, str):
            return True
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z", value):
            return False
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True

    @checker.checks("date", raises=ValueError)
    def valid_date(value):
        return not isinstance(value, str) or date.fromisoformat(value).isoformat() == value

    return checker


@lru_cache(maxsize=None)
def _validator(entity):
    path = files("retail").joinpath("contracts", f"{entity}.schema.json")
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=_format_checker())


def validate_record(entity, record):
    errors = sorted(_validator(entity).iter_errors(record), key=lambda x: str(list(x.path)))
    if errors:
        error = errors[0]
        field = ".".join(str(x) for x in error.path) or "<record>"
        raise ContractError(f"{entity}.{field}: {error.message}")


def validate_seed(data):
    """Fail closed on bad source keys, references, stock and commercial settings."""
    keys = {
        "products": ("product_id",),
        "locations": ("location_id",),
        "customers": ("customer_id",),
        "memberships": ("membership_id",),
        "suppliers": ("supplier_id",),
        "promotions": ("promotion_id", "rule_version"),
        "promotion_products": ("promotion_id", "rule_version", "product_id"),
        "inventory_policies": ("location_id", "product_id"),
        "inventory_balances": ("location_id", "product_id"),
    }
    if set(data) != set(keys):
        raise ContractError("Seed must contain exactly the nine declared reference entities")
    indexed = {}
    for entity, columns in keys.items():
        seen = set()
        for row in data[entity]:
            validate_record(entity, row)
            key = tuple(row[c] for c in columns)
            if key in seen:
                raise ContractError(f"Duplicate {entity} key {key}")
            seen.add(key)
        indexed[entity] = seen
    if not data["products"] or not data["locations"]:
        raise ContractError("At least one product and location are required")
    for name, column in [("products", "sku"), ("locations", "location_code")]:
        values = [r[column] for r in data[name]]
        if len(values) != len(set(values)):
            raise ContractError(f"Duplicate alternate key {name}.{column}")
    barcodes = [r["barcode"] for r in data["products"] if r["barcode"] is not None]
    if len(barcodes) != len(set(barcodes)):
        raise ContractError("Duplicate non-null product barcode")
    for p in data["products"]:
        if Decimal(p["list_price"]) <= 0 or Decimal(p["unit_cost"]) <= 0:
            raise ContractError("Product price and cost must be positive")
    members = [r["customer_id"] for r in data["memberships"]]
    if len(members) != len(set(members)):
        raise ContractError("A customer may have at most one membership")
    for row in data["memberships"]:
        if (row["customer_id"],) not in indexed["customers"]:
            raise ContractError("Membership references an unknown customer")
    for row in data["promotions"]:
        if row["valid_from"] >= row["valid_to"]:
            raise ContractError("Promotion validity must be a nonempty half-open interval")
        if not 0 <= Decimal(row["discount_pct"]) <= 100:
            raise ContractError("Promotion percentage is outside [0,100]")
    for row in data["promotion_products"]:
        if (row["promotion_id"], row["rule_version"]) not in indexed["promotions"]:
            raise ContractError("Eligibility references an unknown promotion version")
        if (row["product_id"],) not in indexed["products"]:
            raise ContractError("Eligibility references an unknown product")
    for entity in ["inventory_balances", "inventory_policies"]:
        for row in data[entity]:
            if (row["location_id"],) not in indexed["locations"]:
                raise ContractError(f"{entity} references an unknown location")
            if (row["product_id"],) not in indexed["products"]:
                raise ContractError(f"{entity} references an unknown product")
    if indexed["inventory_balances"] != indexed["inventory_policies"]:
        raise ContractError("Every initialized balance needs exactly one replenishment policy")
    for row in data["inventory_balances"]:
        if not 0 <= row["reserved_qty"] <= row["on_hand_qty"]:
            raise ContractError("Reservations must be between zero and on-hand stock")
    for row in data["inventory_policies"]:
        if (row["preferred_supplier_id"],) not in indexed["suppliers"]:
            raise ContractError("Policy references an unknown supplier")
        if not 0 <= Decimal(row["reorder_fraction"]) <= 1:
            raise ContractError("Reorder fraction is outside [0,1]")
