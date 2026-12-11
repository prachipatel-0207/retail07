"""Python retail source. Only atomic inventory commands are sent to SQL Server."""

import hashlib
import json
from datetime import timedelta
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path

from retail.business_types import business_date, instant, money, stable_id
from retail.delivery import verify
from retail.source_delivery import sale_event
from retail.sources import wire_value
from retail.validation import ContractError, validate_seed


def find(records, key, value):
    return next((r for r in records if r[key] == value), None)


class RetailBusiness:
    def __init__(self, source, config):
        self.source, self.config = source, config
        self.files = source.files

    def setup(self):
        self.source.setup_inventory_requests()
        if (self.files.root / "state.json").exists():
            with self.files.lock():
                self.files.recover(self.source)

    def epoch(self):
        self.files.read()

    def load_seed(self, folder):
        manifest = verify(folder)
        if (
            manifest["metadata"].get("kind") != "SOURCE_REFERENCE_SEED"
            or manifest["metadata"]["config"]["source_epoch"] != self.config["source_epoch"]
        ):
            raise ContractError("Expected a source seed for the selected epoch")
        records = {
            Path(f["path"]).stem: [
                json.loads(line)
                for line in (Path(folder) / f["path"]).read_text(encoding="utf-8").splitlines()
            ]
            for f in manifest["files"]
        }
        validate_seed(records)
        digest = hashlib.sha256((Path(folder) / "manifest.json").read_bytes()).hexdigest()
        self.source.initialize_inventory(
            records["inventory_balances"], manifest["metadata"]["config"]["start_at"], digest
        )
        state = {
            "identity": self.files.identity,
            "seed_digest": digest,
            "version": 0,
            "masters": {k: v for k, v in records.items() if k != "inventory_balances"},
            "sales": {},
            "outbox": {},
            "loyalty_ledger": [],
            "returns": [],
            "orders": [],
            "counts": [],
            "physical": {
                r["location_id"] + "|" + r["product_id"]: r["on_hand_qty"]
                for r in records["inventory_balances"]
            },
            "requests": {},
            "local_receipts": {},
        }
        self.files.initialize(state)
        return {
            "source_epoch": self.config["source_epoch"],
            "products": len(records["products"]),
            "inventory_keys": len(records["inventory_balances"]),
        }

    def run(self, request_id, payload, action):
        return self.files.transact(self.source, request_id, payload, action)

    def stock(self, state, commands, location, product, delta, when, kind, identity, **origin):
        stock = self.source.inventory_balance(location, product)
        if not stock:
            raise ContractError("Unknown inventory key")
        pending = sum(
            c["delta"]
            for c in commands
            if (c["location_id"], c["product_id"]) == (location, product)
        )
        if stock["on_hand_qty"] + pending + delta < stock["reserved_qty"]:
            raise ContractError("Insufficient available source stock")
        command = {
            "movement_id": stable_id("MV-", identity, location, product),
            "location_id": location,
            "product_id": product,
            "delta": delta,
            "effective_ts": wire_value(instant(when)),
            "movement_type": kind,
            **origin,
        }
        commands.append(command)
        key = location + "|" + product
        state["physical"][key] += delta
        if state["physical"][key] < 0:
            raise ContractError("Physical stock cannot be negative")

    def refresh_tier(self, state, customer_id, when):
        if not customer_id:
            return
        member = find(state["masters"]["memberships"], "customer_id", customer_id)
        if not member:
            return
        dates = [
            instant(s["header"]["sale_ts"])
            for s in state["sales"].values()
            if s["header"]["customer_id"] == customer_id
        ]
        dates += [
            instant(r["return_ts"]) for r in state["returns"] if r["customer_id"] == customer_id
        ]
        when = max([instant(when), *dates])
        lower = max(instant(member["enrolled_at"]), when - timedelta(days=365))
        spend = sum(
            (
                Decimal(line["net_amount_ex_tax"])
                for s in state["sales"].values()
                if s["header"]["customer_id"] == customer_id
                and lower <= instant(s["header"]["sale_ts"]) <= when
                for line in s["lines"]
            ),
            Decimal(0),
        )
        refunds = sum(
            (
                Decimal(r["refund_ex_tax"])
                for r in state["returns"]
                if r["customer_id"] == customer_id and lower <= instant(r["return_ts"]) <= when
            ),
            Decimal(0),
        )
        net = spend - refunds
        tier = "GOLD" if net >= 20000 else "SILVER" if net >= 5000 else "BRONZE"
        if tier != member["tier"]:
            member.update(
                tier=tier, tier_effective_at=wire_value(when), updated_at=wire_value(when)
            )

    def purchase(self, request_id, channel, location, lines, when, customer_id=None):
        payload = {
            "operation": "purchase",
            "channel": channel,
            "location": location,
            "lines": lines,
            "when": str(when),
            "customer_id": customer_id,
        }

        def action(state, commands):
            now = instant(when)
            place = find(state["masters"]["locations"], "location_id", location)
            required = {"STORE": "STORE", "ONLINE": "WAREHOUSE"}.get(channel)
            if (
                not place
                or not place["is_active"]
                or place["location_type"] != required
                or not lines
            ):
                raise ContractError("Invalid channel, location or basket")
            customer = (
                find(state["masters"]["customers"], "customer_id", customer_id)
                if customer_id
                else None
            )
            if customer_id and (
                not customer
                or not customer["is_active"]
                or instant(customer["registered_at"]) > now
            ):
                raise ContractError("Unknown, inactive or not-yet-registered customer")
            member = (
                find(state["masters"]["memberships"], "customer_id", customer_id)
                if customer_id
                else None
            )
            if member and instant(member["enrolled_at"]) > now:
                member = None
            sale = stable_id("S-", self.config["source_epoch"], request_id)
            header = {
                "sale_id": sale,
                "receipt_number": sale,
                "channel": channel,
                "selling_location_id": location,
                "customer_id": customer_id,
                "sale_ts": wire_value(now),
                "business_date": business_date(now).isoformat(),
                "currency": "INR",
                "status": "COMPLETED",
                "line_count": len(lines),
                "created_at": wire_value(now),
            }
            record = {"header": header, "lines": [], "snapshots": []}
            seen = set()
            for number, item in enumerate(lines, 1):
                product, qty = item["product_id"], item["quantity"]
                if type(qty) is not int or qty <= 0 or qty > 2147483647 or product in seen:
                    raise ContractError(
                        "Purchase quantities must be positive integers with distinct products"
                    )
                seen.add(product)
                p = find(state["masters"]["products"], "product_id", product)
                if not p or not p["is_active"]:
                    raise ContractError("Unknown or inactive product")
                gross = money(qty * Decimal(p["list_price"]))
                eligible = {
                    (e["promotion_id"], e["rule_version"])
                    for e in state["masters"]["promotion_products"]
                    if e["product_id"] == product
                }
                promos = [
                    r
                    for r in state["masters"]["promotions"]
                    if (r["promotion_id"], r["rule_version"]) in eligible
                    and instant(r["valid_from"]) <= now < instant(r["valid_to"])
                    and r["status"] == "ACTIVE"
                    and r["eligible_channel"] in (channel, "ALL")
                    and Decimal(r["minimum_line_gross"]) <= gross
                ]
                promos.sort(
                    key=lambda r: (
                        -Decimal(r["discount_pct"]),
                        r["promotion_id"],
                        -r["rule_version"],
                    )
                )
                promo = promos[0] if promos else None
                discount = (
                    money(gross * Decimal(promo["discount_pct"]) / 100)
                    if promo
                    else Decimal("0.00")
                )
                if promo and promo["maximum_line_discount"] is not None:
                    discount = min(discount, Decimal(promo["maximum_line_discount"]))
                net = gross - discount
                tax = money(net * Decimal("0.05"))
                points = int(net // 10) if member else 0
                line = {
                    "sale_id": sale,
                    "line_no": number,
                    "product_id": product,
                    "fulfillment_location_id": location,
                    "quantity": qty,
                    "unit_price": p["list_price"],
                    "promotion_id": promo["promotion_id"] if promo else None,
                    "promotion_rule_version": promo["rule_version"] if promo else None,
                    "gross_amount": f"{gross:.2f}",
                    "discount_amount": f"{discount:.2f}",
                    "net_amount_ex_tax": f"{net:.2f}",
                    "tax_amount": f"{tax:.2f}",
                    "total_amount": f"{net + tax:.2f}",
                    "points_earned": points,
                    "revision": 1,
                }
                self.stock(
                    state,
                    commands,
                    location,
                    product,
                    -qty,
                    now,
                    "SALE_ISSUE",
                    (sale, number),
                    sale_id=sale,
                    sale_line_no=number,
                )
                if points:
                    state["loyalty_ledger"].append(
                        {
                            "loyalty_entry_id": stable_id("LP-", sale, number),
                            "membership_id": member["membership_id"],
                            "entry_type": "EARN",
                            "points_delta": points,
                            "sale_id": sale,
                            "sale_line_no": number,
                            "return_id": None,
                            "return_line_no": None,
                            "rule_version": 1,
                            "posted_at": wire_value(now),
                        }
                    )
                    member.update(
                        points_balance=member["points_balance"] + points, updated_at=wire_value(now)
                    )
                body = sale_event(
                    {
                        **line,
                        "sale_line_count": len(lines),
                        "channel": channel,
                        "selling_location_id": location,
                        "customer_id": customer_id,
                        "sku": p["sku"],
                        "currency": "INR",
                        "sale_ts": now,
                        "business_date": business_date(now),
                        "status": "COMPLETED",
                        "source_context": {
                            "origin": "TRANSACTION_SNAPSHOT",
                            "captured_at": now,
                            "selling_location": place,
                            "fulfillment_location": place,
                            "product": p,
                            "customer": customer,
                            "membership": member,
                            "promotion": promo,
                        },
                    },
                    self.config,
                )
                # Freeze each observation before later membership changes.
                body = json.loads(json.dumps(body))
                record["lines"].append(line)
                record["snapshots"].append(body)
                if channel == "ONLINE":
                    state["outbox"][body["event_id"]] = {
                        "event_id": body["event_id"],
                        "sale_id": sale,
                        "sale_line_no": number,
                        "event_type": "ONLINE_SALE_LINE",
                        "schema_version": body["schema_version"],
                        "payload_json": json.dumps(body),
                        "occurred_at": wire_value(now),
                        "published_at": None,
                        "publish_attempts": 0,
                        "channel": "ONLINE",
                    }
            state["sales"][sale] = record
            self.refresh_tier(state, customer_id, now)
            return {"sale_id": sale, "lines": len(lines), "channel": channel}

        return self.run(request_id, payload, action)

    def return_sale(
        self, request_id, sale_id, line_no, qty, location, when, disposition="SELLABLE"
    ):
        payload = {
            "operation": "return",
            "sale_id": sale_id,
            "line_no": line_no,
            "qty": qty,
            "location": location,
            "when": str(when),
            "disposition": disposition,
        }

        def action(state, commands):
            now = instant(when)
            sale = state["sales"].get(sale_id)
            original = find(sale["lines"], "line_no", line_no) if sale else None
            if (
                not original
                or type(qty) is not int
                or qty <= 0
                or disposition not in {"SELLABLE", "DAMAGED"}
            ):
                raise ContractError("Invalid original sale or return request")
            h = sale["header"]
            if not instant(h["sale_ts"]) <= now <= instant(h["sale_ts"]) + timedelta(days=30):
                raise ContractError("Return outside the 30-day window")
            prior = [
                r
                for r in state["returns"]
                if r["original_sale_id"] == sale_id and r["original_sale_line_no"] == line_no
            ]
            cumulative = sum(r["quantity"] for r in prior) + qty
            if cumulative > original["quantity"]:
                raise ContractError("Return exceeds remaining sold quantity")
            ratio = Decimal(cumulative) / original["quantity"]
            refund = money(Decimal(original["net_amount_ex_tax"]) * ratio) - sum(
                (Decimal(r["refund_ex_tax"]) for r in prior), Decimal(0)
            )
            tax = money(Decimal(original["tax_amount"]) * ratio) - sum(
                (Decimal(r["tax_refund"]) for r in prior), Decimal(0)
            )
            points = int(
                (Decimal(original["points_earned"]) * ratio).to_integral_value(rounding=ROUND_FLOOR)
            ) - sum(r["points_reversed"] for r in prior)
            place = find(state["masters"]["locations"], "location_id", location)
            if not place or not place["is_active"]:
                raise ContractError("Unknown return location")
            ret = stable_id("R-", self.config["source_epoch"], request_id)
            row = {
                "return_id": ret,
                "line_no": 1,
                "customer_id": h["customer_id"],
                "return_location_id": location,
                "return_channel": "STORE" if place["location_type"] == "STORE" else "ONLINE",
                "return_ts": wire_value(now),
                "business_date": business_date(now).isoformat(),
                "reason_code": "DEMO_RETURN",
                "status": "ACCEPTED",
                "original_sale_id": sale_id,
                "original_sale_line_no": line_no,
                "quantity": qty,
                "refund_ex_tax": f"{refund:.2f}",
                "tax_refund": f"{tax:.2f}",
                "refund_total": f"{refund + tax:.2f}",
                "disposition": disposition,
                "points_reversed": points,
                "revision": 1,
            }
            state["returns"].append(row)
            if disposition == "SELLABLE":
                self.stock(
                    state,
                    commands,
                    location,
                    original["product_id"],
                    qty,
                    now,
                    "SELLABLE_RETURN",
                    ret,
                    return_id=ret,
                    return_line_no=1,
                )
            if points:
                member = find(state["masters"]["memberships"], "customer_id", h["customer_id"])
                state["loyalty_ledger"].append(
                    {
                        "loyalty_entry_id": stable_id("LP-", ret),
                        "membership_id": member["membership_id"],
                        "entry_type": "REVERSAL",
                        "points_delta": -points,
                        "sale_id": None,
                        "sale_line_no": None,
                        "return_id": ret,
                        "return_line_no": 1,
                        "rule_version": 1,
                        "posted_at": wire_value(now),
                    }
                )
                member.update(
                    points_balance=member["points_balance"] - points, updated_at=wire_value(now)
                )
            self.refresh_tier(state, h["customer_id"], now)
            return {"return_id": ret, "refund_total": str(refund + tax), "points_reversed": points}

        return self.run(request_id, payload, action)

    def replenish(self, request_id, when):
        def action(state, commands):
            orders = []
            balances = {
                (r["location_id"], r["product_id"]): r for r in self.source.inventory_rows()
            }
            for p in state["masters"]["inventory_policies"]:
                b = balances[(p["location_id"], p["product_id"])]
                available = b["on_hand_qty"] - b["reserved_qty"]
                from decimal import ROUND_CEILING

                threshold = int(
                    (
                        Decimal(p["target_stock_qty"]) * Decimal(p["reorder_fraction"])
                    ).to_integral_value(rounding=ROUND_CEILING)
                )
                if not p["is_enabled"] or available > threshold:
                    continue
                outstanding = sum(
                    o["quantity"]
                    for o in state["orders"]
                    if o["location_id"] == p["location_id"]
                    and o["product_id"] == p["product_id"]
                    and o["status"] == "OPEN"
                )
                qty = max(p["target_stock_qty"] - (available + outstanding), 0)
                if not qty:
                    continue
                identifier = stable_id("PO-", request_id, p["location_id"], p["product_id"])
                state["orders"].append(
                    {
                        "order_id": identifier,
                        "supplier_id": p["preferred_supplier_id"],
                        "location_id": p["location_id"],
                        "product_id": p["product_id"],
                        "quantity": qty,
                        "expected_at": wire_value(
                            instant(when) + timedelta(minutes=p["lead_time_minutes"])
                        ),
                        "status": "OPEN",
                    }
                )
                orders.append(identifier)
            return {"orders_created": orders}

        return self.run(request_id, {"operation": "replenish", "when": str(when)}, action)

    def receive_due(self, request_id, when):
        def action(state, commands):
            receipts = []
            for order in state["orders"]:
                if order["status"] != "OPEN" or instant(order["expected_at"]) > instant(when):
                    continue
                receipt = stable_id("GR-", order["order_id"])
                self.stock(
                    state,
                    commands,
                    order["location_id"],
                    order["product_id"],
                    order["quantity"],
                    when,
                    "RECEIPT",
                    (receipt, 1),
                    receipt_id=receipt,
                    receipt_line_no=1,
                )
                order.update(
                    status="RECEIVED", receipt_id=receipt, received_at=wire_value(instant(when))
                )
                receipts.append(receipt)
            return {"receipts": receipts}

        return self.run(request_id, {"operation": "receive", "when": str(when)}, action)

    def count(self, request_id, when, losses=None):
        losses = losses or []

        def action(state, commands):
            for item in losses:
                key = item["location_id"] + "|" + item["product_id"]
                if (
                    type(item["quantity"]) is not int
                    or item["quantity"] <= 0
                    or key not in state["physical"]
                    or state["physical"][key] < item["quantity"]
                ):
                    raise ContractError("Invalid hidden physical loss")
                state["physical"][key] -= item["quantity"]
            identifier = stable_id("COUNT-", request_id)
            stock = sorted(
                self.source.inventory_rows(), key=lambda r: (r["location_id"], r["product_id"])
            )
            for number, r in enumerate(stock, 1):
                state["counts"].append(
                    {
                        "count_id": identifier,
                        "line_no": number,
                        "location_id": r["location_id"],
                        "product_id": r["product_id"],
                        "count_ts": wire_value(instant(when)),
                        "cutoff_movement_seq": r["last_movement_seq"],
                        "physical_qty": state["physical"][r["location_id"] + "|" + r["product_id"]],
                        "count_version": 1,
                        "observed_by": "SOURCE_SIMULATOR",
                    }
                )
            return {"count_id": identifier, "counted_keys": len(stock)}

        return self.run(
            request_id, {"operation": "count", "when": str(when), "losses": losses}, action
        )
