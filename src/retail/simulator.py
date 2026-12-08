"""Seeded source purchase generator; all purchases go through atomic SQL business logic."""

import random
from datetime import timedelta

from retail.business import instant
from retail.validation import ContractError


def simulate(business, run_id, baskets, start_at, seed=7):
    if not 1 <= baskets <= 10000 or not 1 <= len(run_id) <= 40:
        raise ContractError("Use 1–10000 baskets and a run ID of 1–40 characters")
    source = business.source
    products = [
        r["product_id"]
        for r in source._rows(
            "SELECT product_id FROM dbo.product WHERE is_active=1 ORDER BY product_id"
        )
    ]
    places = source._rows(
        "SELECT location_id,location_type FROM dbo.location WHERE is_active=1 ORDER BY location_id"
    )
    customers = [
        r["customer_id"]
        for r in source._rows(
            "SELECT customer_id FROM dbo.customer WHERE is_active=1 ORDER BY customer_id"
        )
    ]
    stores = [r["location_id"] for r in places if r["location_type"] == "STORE"]
    warehouses = [r["location_id"] for r in places if r["location_type"] == "WAREHOUSE"]
    if not products or not stores or not warehouses:
        raise ContractError("Load source reference data before generating purchases")
    rng = random.Random(seed)
    start = instant(start_at)
    results = []
    for number in range(baskets):
        channel = "STORE" if number % 2 == 0 else "ONLINE"
        location = rng.choice(stores if channel == "STORE" else warehouses)
        items = [
            {"product_id": p, "quantity": rng.randint(1, 3)}
            for p in rng.sample(products, min(len(products), rng.randint(1, 3)))
        ]
        customer = rng.choice(customers) if customers and rng.random() < 0.8 else None
        when = start + timedelta(minutes=number)
        request = f"{run_id}:sale:{number}"
        result = business.purchase(request, channel, location, items, when, customer)
        business.replenish(f"{run_id}:refill:{number}", when)
        business.receive_due(f"{run_id}:receive:{number}", when)
        results.append(result)
    return {"run_id": run_id, "baskets": len(results), "source_results": results}
