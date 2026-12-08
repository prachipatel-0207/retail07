"""Atomic local retailer simulation. SQL remains the inventory authority."""

import hashlib
import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal
from pathlib import Path

from retail.delivery import json_line, verify
from retail.source_delivery import sale_event
from retail.sources import wire_value
from retail.validation import ContractError, validate_seed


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


class RetailBusiness:
    def __init__(self, source, config):
        self.source, self.config, self.db = source, config, source.connection

    def setup(self):
        self.db.execute("""
        IF OBJECT_ID('deployment.source_dataset','U') IS NULL
          CREATE TABLE deployment.source_dataset(slot int PRIMARY KEY CHECK(slot=1),
            source_epoch varchar(80) NOT NULL,seed_digest char(64) NOT NULL);
        IF OBJECT_ID('deployment.request_log','U') IS NULL
          CREATE TABLE deployment.request_log(request_id varchar(80) PRIMARY KEY,
            request_hash char(64) NOT NULL,result_json nvarchar(max) NOT NULL);
        IF OBJECT_ID('deployment.physical_state','U') IS NULL
          CREATE TABLE deployment.physical_state(location_id varchar(40),product_id varchar(40),
            physical_qty int NOT NULL CHECK(physical_qty>=0),PRIMARY KEY(location_id,product_id));
        IF OBJECT_ID('deployment.sale_line_snapshot','U') IS NULL
          CREATE TABLE deployment.sale_line_snapshot(
            sale_id varchar(40) NOT NULL,line_no int NOT NULL,
            payload_json nvarchar(max) NOT NULL CHECK(ISJSON(payload_json)=1),
            PRIMARY KEY(sale_id,line_no),
            FOREIGN KEY(sale_id,line_no) REFERENCES dbo.sale_line(sale_id,line_no));
        """)
        self.db.commit()

    @contextmanager
    def transaction(self):
        try:
            self.db.execute("IF @@TRANCOUNT=0 BEGIN TRANSACTION;")
            self.db.execute("""DECLARE @r int; EXEC @r=sys.sp_getapplock
              @Resource='RetailPS07-source-writer',@LockMode='Exclusive',
              @LockOwner='Transaction',@LockTimeout=10000;
              IF @r<0 THROW 51000,'Could not obtain source writer lock.',1;""")
            yield
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

    def insert(self, table, row):
        allowed = {
            "product",
            "location",
            "customer",
            "loyalty_membership",
            "supplier",
            "promotion",
            "promotion_product",
            "inventory_balance",
            "inventory_policy",
            "inventory_movement",
            "sale_header",
            "sale_line",
            "event_outbox",
            "loyalty_ledger",
            "return_header",
            "return_line",
            "replenishment_order",
            "replenishment_order_line",
            "goods_receipt",
            "goods_receipt_line",
            "physical_count",
        }
        if table not in allowed:
            raise ContractError("Unknown operational table")
        columns = ",".join(f"[{key}]" for key in row)
        self.db.execute(
            f"INSERT dbo.[{table}]({columns}) VALUES({','.join('?' for _ in row)});", *row.values()
        )

    def epoch(self):
        rows = self.source._rows("SELECT source_epoch FROM deployment.source_dataset WHERE slot=1;")
        if not rows or rows[0]["source_epoch"] != self.config["source_epoch"]:
            raise ContractError("Source database epoch does not match configuration")

    def load_seed(self, folder):
        folder = Path(folder)
        manifest = verify(folder)
        if manifest["metadata"].get("kind") != "SOURCE_REFERENCE_SEED":
            raise ContractError("Expected a validated source-reference seed delivery")
        epoch = manifest["metadata"]["config"]["source_epoch"]
        if epoch != self.config["source_epoch"]:
            raise ContractError("Seed epoch differs from source configuration")
        digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
        data = {
            Path(item["path"]).stem: [
                json.loads(line)
                for line in (folder / item["path"]).read_text(encoding="utf-8").splitlines()
            ]
            for item in manifest["files"]
        }
        validate_seed(data)
        mapping = [
            ("products", "product"),
            ("locations", "location"),
            ("customers", "customer"),
            ("memberships", "loyalty_membership"),
            ("suppliers", "supplier"),
            ("promotions", "promotion"),
            ("promotion_products", "promotion_product"),
            ("inventory_balances", "inventory_balance"),
            ("inventory_policies", "inventory_policy"),
        ]
        start = instant(manifest["metadata"]["config"]["start_at"])
        with self.transaction():
            existing = self.source._rows(
                "SELECT source_epoch,seed_digest FROM deployment.source_dataset;"
            )
            if existing:
                if existing[0] != {"source_epoch": epoch, "seed_digest": digest}:
                    raise ContractError("Database already belongs to a different seed/epoch")
                return {"already_loaded": True, "source_epoch": epoch}
            if self.source._rows("SELECT TOP(1) product_id FROM dbo.product;"):
                raise ContractError("Refusing to seed a nonempty unregistered source database")
            for entity, table in mapping:
                for original in data[entity]:
                    row = dict(original)
                    for key in row:
                        if key.endswith("_at") or key in {
                            "valid_from",
                            "valid_to",
                            "tier_effective_at",
                        }:
                            row[key] = instant(row[key]) if row[key] is not None else None
                    if table == "inventory_balance":
                        row["last_movement_seq"] = 1
                    self.insert(table, row)
            for row in data["inventory_balances"]:
                self.db.execute(
                    "INSERT deployment.physical_state VALUES(?,?,?);",
                    row["location_id"],
                    row["product_id"],
                    row["on_hand_qty"],
                )
                self.insert(
                    "inventory_movement",
                    {
                        "movement_id": stable_id(
                            "MV-", "OPENING", epoch, row["location_id"], row["product_id"]
                        ),
                        "location_id": row["location_id"],
                        "product_id": row["product_id"],
                        "movement_seq": 1,
                        "effective_ts": start,
                        "movement_type": "OPENING",
                        "signed_qty": row["on_hand_qty"],
                        "unit_cost": row["unit_cost"],
                        "created_at": start,
                    },
                )
            self.db.execute("INSERT deployment.source_dataset VALUES(1,?,?);", epoch, digest)
        return {
            "source_epoch": epoch,
            "products": len(data["products"]),
            "inventory_keys": len(data["inventory_balances"]),
        }

    def run(self, request_id, payload, action):
        if not isinstance(request_id, str) or not 1 <= len(request_id) <= 80:
            raise ContractError("Request identity must contain 1–80 characters")
        digest = hashlib.sha256(json_line(payload).encode()).hexdigest()
        with self.transaction():
            self.epoch()
            previous = self.source._rows(
                "SELECT request_hash,result_json FROM deployment.request_log WHERE request_id=?;",
                request_id,
            )
            if previous:
                if previous[0]["request_hash"] != digest:
                    raise ContractError("Request ID reused with a different payload")
                return json.loads(previous[0]["result_json"])
            result = action()
            self.db.execute(
                "INSERT deployment.request_log VALUES(?,?,?);",
                request_id,
                digest,
                json.dumps(result, default=wire_value),
            )
            return result

    def stock(self, location, product, delta, when, kind, identity, **origin):
        rows = self.source._rows(
            "SELECT * FROM dbo.inventory_balance WITH(UPDLOCK,HOLDLOCK) WHERE location_id=? AND product_id=?;",
            location,
            product,
        )
        if not rows:
            raise ContractError("Unknown inventory key")
        row = rows[0]
        if row["on_hand_qty"] + delta < row["reserved_qty"]:
            raise ContractError("Insufficient available source stock")
        seq = row["last_movement_seq"] + 1
        self.db.execute(
            "UPDATE dbo.inventory_balance SET on_hand_qty=on_hand_qty+?,last_movement_seq=?,updated_at=? WHERE location_id=? AND product_id=?;",
            delta,
            seq,
            when,
            location,
            product,
        )
        self.db.execute(
            "UPDATE deployment.physical_state SET physical_qty=physical_qty+? WHERE location_id=? AND product_id=?;",
            delta,
            location,
            product,
        )
        self.insert(
            "inventory_movement",
            {
                "movement_id": stable_id("MV-", identity, location, product),
                "location_id": location,
                "product_id": product,
                "movement_seq": seq,
                "effective_ts": when,
                "movement_type": kind,
                "signed_qty": delta,
                "unit_cost": row["unit_cost"],
                "created_at": when,
                **origin,
            },
        )

    def refresh_tier(self, customer_id, when):
        if not customer_id:
            return
        members = self.source._rows(
            "SELECT membership_id,tier,enrolled_at FROM dbo.loyalty_membership WHERE customer_id=?;",
            customer_id,
        )
        if not members:
            return
        member = members[0]
        # Parallel producers can commit an older planned event after a newer one.
        # Keep the current tier evaluated through the latest customer event rather
        # than temporarily regressing it to the older purchase's event time.
        latest = self.source._rows(
            """SELECT MAX(t.event_at) latest FROM (
            SELECT MAX(sale_ts) event_at FROM dbo.sale_header WHERE customer_id=?
            UNION ALL SELECT MAX(return_ts) event_at FROM dbo.return_header WHERE customer_id=?
            ) t;""",
            customer_id,
            customer_id,
        )[0]["latest"]
        if latest is not None:
            when = max(when, latest)
        lower = max(member["enrolled_at"], when - timedelta(days=365))
        spend = self.source._rows(
            "SELECT COALESCE(SUM(l.net_amount_ex_tax),0) value FROM dbo.sale_header h JOIN dbo.sale_line l ON l.sale_id=h.sale_id WHERE h.customer_id=? AND h.sale_ts>=? AND h.sale_ts<=?;",
            customer_id,
            lower,
            when,
        )[0]["value"]
        refunds = self.source._rows(
            "SELECT COALESCE(SUM(l.refund_ex_tax),0) value FROM dbo.return_header h JOIN dbo.return_line l ON l.return_id=h.return_id WHERE h.customer_id=? AND h.return_ts>=? AND h.return_ts<=?;",
            customer_id,
            lower,
            when,
        )[0]["value"]
        net = spend - refunds
        tier = "GOLD" if net >= 20000 else "SILVER" if net >= 5000 else "BRONZE"
        if tier != member["tier"]:
            self.db.execute(
                "UPDATE dbo.loyalty_membership SET tier=?,tier_effective_at=?,updated_at=? WHERE membership_id=?;",
                tier,
                when,
                when,
                member["membership_id"],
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

        def action():
            now = instant(when)
            places = self.source._rows(
                "SELECT * FROM dbo.location WHERE location_id=? AND is_active=1;",
                location,
            )
            required = {"STORE": "STORE", "ONLINE": "WAREHOUSE"}.get(channel)
            if not places or places[0]["location_type"] != required or not lines:
                raise ContractError("Channel/stock location or basket is invalid")
            customers = (
                self.source._rows(
                    "SELECT * FROM dbo.customer WHERE customer_id=? AND registered_at<=? AND is_active=1;",
                    customer_id,
                    now,
                )
                if customer_id
                else []
            )
            if customer_id and not customers:
                raise ContractError("Unknown/inactive or not-yet-registered customer")
            member = (
                self.source._rows(
                    "SELECT * FROM dbo.loyalty_membership WHERE customer_id=? AND enrolled_at<=?;",
                    customer_id,
                    now,
                )
                if customer_id
                else []
            )
            sale = stable_id("S-", self.config["source_epoch"], request_id)
            self.insert(
                "sale_header",
                {
                    "sale_id": sale,
                    "receipt_number": sale,
                    "channel": channel,
                    "selling_location_id": location,
                    "customer_id": customer_id,
                    "sale_ts": now,
                    "business_date": business_date(now),
                    "currency": "INR",
                    "status": "COMPLETED",
                    "line_count": len(lines),
                    "created_at": now,
                },
            )
            seen = set()
            for number, item in enumerate(lines, 1):
                product, qty = item["product_id"], item["quantity"]
                if type(qty) is not int or qty <= 0 or product in seen:
                    raise ContractError(
                        "Purchase quantities must be positive; duplicate products are disallowed"
                    )
                seen.add(product)
                master = self.source._rows(
                    "SELECT * FROM dbo.product WHERE product_id=? AND is_active=1;", product
                )
                if not master:
                    raise ContractError("Unknown/inactive product")
                p = master[0]
                gross = money(qty * p["list_price"])
                promos = self.source._rows(
                    """SELECT TOP(1) p.* FROM dbo.promotion p JOIN dbo.promotion_product e
                  ON p.promotion_id=e.promotion_id AND p.rule_version=e.rule_version
                  WHERE e.product_id=? AND p.valid_from<=? AND p.valid_to>? AND p.status='ACTIVE'
                  AND p.eligible_channel IN (?, 'ALL') AND p.minimum_line_gross<=?
                  ORDER BY p.discount_pct DESC,p.promotion_id,p.rule_version DESC;""",
                    product,
                    now,
                    now,
                    channel,
                    gross,
                )
                promo = promos[0] if promos else None
                discount = money(gross * promo["discount_pct"] / 100) if promo else Decimal("0.00")
                if promo and promo["maximum_line_discount"] is not None:
                    discount = min(discount, promo["maximum_line_discount"])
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
                    "gross_amount": gross,
                    "discount_amount": discount,
                    "net_amount_ex_tax": net,
                    "tax_amount": tax,
                    "total_amount": net + tax,
                    "points_earned": points,
                    "revision": 1,
                }
                self.insert("sale_line", line)
                self.stock(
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
                    self.insert(
                        "loyalty_ledger",
                        {
                            "loyalty_entry_id": stable_id("LP-", sale, number),
                            "membership_id": member[0]["membership_id"],
                            "entry_type": "EARN",
                            "points_delta": points,
                            "sale_id": sale,
                            "sale_line_no": number,
                            "rule_version": 1,
                            "posted_at": now,
                        },
                    )
                    self.db.execute(
                        "UPDATE dbo.loyalty_membership SET points_balance=points_balance+?,updated_at=? WHERE membership_id=?;",
                        points,
                        now,
                        member[0]["membership_id"],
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
                            "selling_location": places[0],
                            "fulfillment_location": places[0],
                            "product": p,
                            "customer": customers[0] if customers else None,
                            "membership": member[0] if member else None,
                            "promotion": promo,
                        },
                    },
                    self.config,
                )
                self.db.execute(
                    "INSERT deployment.sale_line_snapshot(sale_id,line_no,payload_json) VALUES(?,?,?);",
                    sale,
                    number,
                    json.dumps(body, ensure_ascii=False),
                )
                if channel == "ONLINE":
                    self.insert(
                        "event_outbox",
                        {
                            "event_id": body["event_id"],
                            "sale_id": sale,
                            "sale_line_no": number,
                            "event_type": "ONLINE_SALE_LINE",
                            "schema_version": body["schema_version"],
                            "payload_json": json.dumps(body),
                            "occurred_at": now,
                            "published_at": None,
                            "publish_attempts": 0,
                        },
                    )
            self.refresh_tier(customer_id, now)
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

        def action():
            now = instant(when)
            rows = self.source._rows(
                "SELECT l.*,h.customer_id,h.sale_ts FROM dbo.sale_line l JOIN dbo.sale_header h ON h.sale_id=l.sale_id WHERE l.sale_id=? AND l.line_no=?;",
                sale_id,
                line_no,
            )
            if (
                not rows
                or type(qty) is not int
                or qty <= 0
                or disposition not in {"SELLABLE", "DAMAGED"}
            ):
                raise ContractError("Invalid original sale/return request")
            original = rows[0]
            if not original["sale_ts"] <= now <= original["sale_ts"] + timedelta(days=30):
                raise ContractError("Return outside the declared 30-day window")
            prior = self.source._rows(
                "SELECT COALESCE(SUM(quantity),0) qty,COALESCE(SUM(refund_ex_tax),0) net,COALESCE(SUM(tax_refund),0) tax,COALESCE(SUM(points_reversed),0) points FROM dbo.return_line WHERE original_sale_id=? AND original_sale_line_no=?;",
                sale_id,
                line_no,
            )[0]
            cumulative = prior["qty"] + qty
            if cumulative > original["quantity"]:
                raise ContractError("Return exceeds remaining sold quantity")
            ratio = Decimal(cumulative) / original["quantity"]
            refund = money(original["net_amount_ex_tax"] * ratio) - prior["net"]
            tax = money(original["tax_amount"] * ratio) - prior["tax"]
            points = (
                int(
                    (Decimal(original["points_earned"]) * ratio).to_integral_value(
                        rounding=ROUND_FLOOR
                    )
                )
                - prior["points"]
            )
            ret = stable_id("R-", self.config["source_epoch"], request_id)
            kind = self.source._rows(
                "SELECT location_type FROM dbo.location WHERE location_id=? AND is_active=1;",
                location,
            )
            if not kind:
                raise ContractError("Unknown return location")
            self.insert(
                "return_header",
                {
                    "return_id": ret,
                    "customer_id": original["customer_id"],
                    "return_location_id": location,
                    "return_channel": "STORE" if kind[0]["location_type"] == "STORE" else "ONLINE",
                    "return_ts": now,
                    "business_date": business_date(now),
                    "reason_code": "DEMO_RETURN",
                    "status": "ACCEPTED",
                },
            )
            self.insert(
                "return_line",
                {
                    "return_id": ret,
                    "line_no": 1,
                    "original_sale_id": sale_id,
                    "original_sale_line_no": line_no,
                    "quantity": qty,
                    "refund_ex_tax": refund,
                    "tax_refund": tax,
                    "refund_total": refund + tax,
                    "disposition": disposition,
                    "points_reversed": points,
                    "revision": 1,
                },
            )
            if disposition == "SELLABLE":
                self.stock(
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
                member = self.source._rows(
                    "SELECT membership_id FROM dbo.loyalty_membership WHERE customer_id=?;",
                    original["customer_id"],
                )[0]["membership_id"]
                self.insert(
                    "loyalty_ledger",
                    {
                        "loyalty_entry_id": stable_id("LP-", ret),
                        "membership_id": member,
                        "entry_type": "REVERSAL",
                        "points_delta": -points,
                        "return_id": ret,
                        "return_line_no": 1,
                        "rule_version": 1,
                        "posted_at": now,
                    },
                )
                self.db.execute(
                    "UPDATE dbo.loyalty_membership SET points_balance=points_balance-?,updated_at=? WHERE membership_id=?;",
                    points,
                    now,
                    member,
                )
            self.refresh_tier(original["customer_id"], now)
            return {"return_id": ret, "refund_total": str(refund + tax), "points_reversed": points}

        return self.run(request_id, payload, action)

    def replenish(self, request_id, when):
        def action():
            now = instant(when)
            policies = self.source._rows("""SELECT p.*,b.on_hand_qty,b.reserved_qty,b.unit_cost FROM dbo.inventory_policy p
              JOIN dbo.inventory_balance b ON b.location_id=p.location_id AND b.product_id=p.product_id
              WHERE p.is_enabled=1 AND b.on_hand_qty-b.reserved_qty<=CEILING(p.target_stock_qty*p.reorder_fraction);""")
            orders = []
            for p in policies:
                outstanding = self.source._rows(
                    """SELECT COALESCE(SUM(l.ordered_qty-l.received_qty-l.cancelled_qty),0) qty
                 FROM dbo.replenishment_order h JOIN dbo.replenishment_order_line l ON l.order_id=h.order_id
                 WHERE h.destination_location_id=? AND l.product_id=? AND h.status IN ('OPEN','PART_RECEIVED');""",
                    p["location_id"],
                    p["product_id"],
                )[0]["qty"]
                qty = max(
                    p["target_stock_qty"] - (p["on_hand_qty"] - p["reserved_qty"] + outstanding), 0
                )
                if not qty:
                    continue
                order = stable_id("PO-", request_id, p["location_id"], p["product_id"])
                self.insert(
                    "replenishment_order",
                    {
                        "order_id": order,
                        "supplier_id": p["preferred_supplier_id"],
                        "destination_location_id": p["location_id"],
                        "created_at": now,
                        "expected_at": now + timedelta(minutes=p["lead_time_minutes"]),
                        "status": "OPEN",
                        "idempotency_key": order,
                    },
                )
                self.insert(
                    "replenishment_order_line",
                    {
                        "order_id": order,
                        "line_no": 1,
                        "product_id": p["product_id"],
                        "ordered_qty": qty,
                        "received_qty": 0,
                        "cancelled_qty": 0,
                        "unit_cost": p["unit_cost"],
                    },
                )
                orders.append(order)
            return {"orders_created": orders}

        return self.run(request_id, {"operation": "replenish", "when": str(when)}, action)

    def receive_due(self, request_id, when):
        def action():
            now = instant(when)
            rows = self.source._rows(
                "SELECT * FROM dbo.replenishment_order WHERE status='OPEN' AND expected_at<=? ORDER BY order_id;",
                now,
            )
            receipts = []
            for order in rows:
                receipt = stable_id("GR-", order["order_id"])
                self.insert(
                    "goods_receipt",
                    {
                        "receipt_id": receipt,
                        "order_id": order["order_id"],
                        "received_at": now,
                        "idempotency_key": receipt,
                    },
                )
                for line in self.source._rows(
                    "SELECT * FROM dbo.replenishment_order_line WHERE order_id=?;",
                    order["order_id"],
                ):
                    qty = line["ordered_qty"] - line["received_qty"] - line["cancelled_qty"]
                    self.insert(
                        "goods_receipt_line",
                        {
                            "receipt_id": receipt,
                            "line_no": line["line_no"],
                            "order_id": order["order_id"],
                            "order_line_no": line["line_no"],
                            "received_qty": qty,
                            "unit_cost": line["unit_cost"],
                        },
                    )
                    self.stock(
                        order["destination_location_id"],
                        line["product_id"],
                        qty,
                        now,
                        "RECEIPT",
                        (receipt, line["line_no"]),
                        receipt_id=receipt,
                        receipt_line_no=line["line_no"],
                    )
                    self.db.execute(
                        "UPDATE dbo.replenishment_order_line SET received_qty=received_qty+? WHERE order_id=? AND line_no=?;",
                        qty,
                        order["order_id"],
                        line["line_no"],
                    )
                self.db.execute(
                    "UPDATE dbo.replenishment_order SET status='RECEIVED' WHERE order_id=?;",
                    order["order_id"],
                )
                receipts.append(receipt)
            return {"receipts": receipts}

        return self.run(request_id, {"operation": "receive", "when": str(when)}, action)

    def count(self, request_id, when, losses=None):
        losses = losses or []

        def action():
            now = instant(when)
            for item in losses:
                if type(item["quantity"]) is not int or item["quantity"] <= 0:
                    raise ContractError("Hidden loss must be a positive whole quantity")
                cur = self.db.execute(
                    "UPDATE deployment.physical_state SET physical_qty=physical_qty-? WHERE location_id=? AND product_id=? AND physical_qty>=?;",
                    item["quantity"],
                    item["location_id"],
                    item["product_id"],
                    item["quantity"],
                )
                if cur.rowcount != 1:
                    raise ContractError(
                        "Hidden loss exceeds physical stock or references unknown stock"
                    )
            identifier = stable_id("COUNT-", request_id)
            rows = self.source._rows(
                "SELECT b.*,p.physical_qty FROM dbo.inventory_balance b JOIN deployment.physical_state p ON p.location_id=b.location_id AND p.product_id=b.product_id ORDER BY b.location_id,b.product_id;"
            )
            for number, row in enumerate(rows, 1):
                self.insert(
                    "physical_count",
                    {
                        "count_id": identifier,
                        "line_no": number,
                        "location_id": row["location_id"],
                        "product_id": row["product_id"],
                        "count_ts": now,
                        "cutoff_movement_seq": row["last_movement_seq"],
                        "physical_qty": row["physical_qty"],
                        "count_version": 1,
                        "observed_by": "SOURCE_SIMULATOR",
                    },
                )
            return {"count_id": identifier, "counted_keys": len(rows)}

        return self.run(
            request_id, {"operation": "count", "when": str(when), "losses": losses}, action
        )
