"""Atomic local retailer simulation. SQL remains the inventory authority."""

import hashlib
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from retail.delivery import json_line


def stable_id(prefix, *parts):
    return prefix + hashlib.sha256(json_line(parts).encode()).hexdigest()[:32]


def instant(value):
    result = (
        datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    )
    if result.tzinfo is not None:
        result = result.astimezone(timezone.utc).replace(tzinfo=None)
    return result


def money(value):
    return Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def business_date(value):
    # Initial source scope is exclusively India, as defined in location contracts.
    return (value + timedelta(hours=5, minutes=30)).date()
