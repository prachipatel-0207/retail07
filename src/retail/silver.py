"""Deterministic local Bronze-to-Silver quality gate and conformed model.

This bounded lab implementation rebuilds from pinned Bronze snapshots. It never
queries or mutates the operational SQL source and never re-sells inventory.
"""

import hashlib
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from retail.business import business_date
from retail.source_delivery import _sale_amounts, _sale_context, event_id
from retail.validation import validate_record

UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))
MIN_TIME = datetime(1970, 1, 1, tzinfo=UTC)


def instant(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(
        parsed.tzinfo is not None and parsed.utcoffset() == timedelta(0),
        "TIMESTAMP",
        "Expected an explicit UTC timestamp",
    )
    return parsed.astimezone(UTC)


def iso(value):
    return instant(value).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def sk(*parts):
    return (int(digest(parts)[:16], 16) & ((1 << 63) - 1)) or 1


def date_sk(day):
    return day.year * 10000 + day.month * 100 + day.day


class Gate(ValueError):
    def __init__(self, rule, reason):
        super().__init__(reason)
        self.rule = rule


def require(condition, rule, reason):
    if not condition:
        raise Gate(rule, reason)


@dataclass
class Item:
    uid: str
    table: str
    row: dict
    body: dict
    child: str = ""


DIMENSIONS = {
    "product": (
        "products",
        "product_id",
        "product_sk",
        "brand category unit_of_measure is_active",
        "sku barcode product_name",
    ),
    "store": (
        "locations",
        "location_id",
        "store_sk",
        "location_type region is_active open_date close_date",
        "location_code location_name time_zone",
    ),
    "customer": (
        None,
        "customer_id",
        "customer_sk",
        "is_active membership_id enrolled_at loyalty_tier",
        "full_name email",
    ),
}


class Builder:
    def __init__(self, config, settings, corrections=None, rejected=None, now=None):
        self.config, self.settings = config, settings
        self.now = now or datetime.now(UTC)
        self.corrections, self.rejected = corrections or {}, rejected or set()
        self.outcomes, self.items = {}, {}
        self.events = {name: defaultdict(lambda: defaultdict(list)) for name in DIMENSIONS}
        self.dims = {name: defaultdict(list) for name in [*DIMENSIONS, "promotion"]}
        self.out = defaultdict(list)
        self.references = defaultdict(list)
        self.members = []
        self.customers = []
        self.promotions = []
        self.sales = []
        self.cdc = []
        self.others = defaultdict(list)
        self.counts = Counter()
        self.aliases = defaultdict(list)

    def item(self, table, row, body=None, child=""):
        uid = digest([self.config["source_epoch"], table, row["_ingest_id"], child])
        correction = self.corrections.get(uid)
        if correction is not None:
            body = correction
        node = Item(uid, table, row, body or {}, child)
        self.items[uid] = node
        self.outcomes[uid] = (None, None)
        try:
            require(
                uid not in self.rejected or correction is not None,
                "REJECTED_RECORD",
                "Explicit correction/reopen is required for a rejected record",
            )
            require(
                row["_source_epoch"] == self.config["source_epoch"],
                "SOURCE_EPOCH",
                "Foreign source epoch",
            )
            if body is None:
                node.body = json.loads(row["raw_payload"])
                from retail.bronze_columns import consistent

                require(
                    consistent(table, row),
                    "BRONZE_PROJECTION",
                    "Extracted Bronze columns differ from the retained raw payload",
                )
            require(isinstance(node.body, dict), "SCHEMA", "JSON record must be an object")
            require(
                node.body.get("source_epoch", self.config["source_epoch"])
                == self.config["source_epoch"],
                "SOURCE_EPOCH",
                "Foreign payload epoch",
            )
        except (ValueError, TypeError) as error:
            self.fail(node, getattr(error, "rule", "MALFORMED_JSON"), str(error))
        return node

    def fail(self, node, rule, reason):
        self.outcomes[node.uid] = (rule, reason)

    def checked(self, node, action):
        if self.outcomes[node.uid][0]:
            return False
        try:
            action()
            return True
        except (ValueError, TypeError, KeyError, AttributeError, ArithmeticError) as error:
            self.fail(node, getattr(error, "rule", "SCHEMA"), str(error))
            return False

    def child(self, node, body, label):
        return self.item(node.table, node.row, body, node.child + label)

    def observe(self, name, node, body=None, effective=None):
        value = body or node.body
        schema, key, _, tracked, type1 = DIMENSIONS[name]
        if schema:
            validate_record(schema, value)
        fields = [key, *tracked.split(), *type1.split()]
        if name == "product":
            fields.append("barcode")
        attrs = {field: value.get(field) for field in set(fields)}
        self.events[name][value[key]][instant(effective or value["updated_at"])].append(
            (node, attrs)
        )

    def customer(self, node):
        validate_record("customers", node.body)
        require(
            instant(node.body["registered_at"]) <= instant(node.body["updated_at"]),
            "CUSTOMER_DATE",
            "Customer update precedes registration",
        )
        self.customers.append(node)

    def member(self, node):
        validate_record("memberships", node.body)
        require(
            instant(node.body["enrolled_at"]) <= instant(node.body["tier_effective_at"]),
            "MEMBERSHIP_DATE",
            "Tier effective time precedes enrollment",
        )
        self.members.append(node)

    def promotion(self, node):
        validate_record("promotions", node.body)
        require(
            instant(node.body["valid_from"]) < instant(node.body["valid_to"]),
            "PROMOTION_RANGE",
            "Promotion end must follow start",
        )
        require(
            0 <= Decimal(node.body["discount_pct"]) <= 100,
            "PROMOTION_RANGE",
            "Percentage must be 0..100",
        )
        self.promotions.append(node)

    def sale_base(self, node):
        body = node.body
        validate_record("sale_event", body)
        require(
            (node.table == "store_sale_lines" and body["channel"] == "STORE")
            or (node.table == "online_sale_events" and body["channel"] == "ONLINE"),
            "CHANNEL_SOURCE",
            "Sales channel differs from its source feed",
        )
        _sale_amounts(body)
        _sale_context(body)
        require(
            body["event_id"]
            == event_id(self.config, body["sale_id"], body["line_no"], body["revision"]),
            "EVENT_ID",
            "Sale event identity does not match its business key",
        )
        require(
            0 < body["quantity"] <= 2147483647,
            "QUANTITY_RANGE",
            "Sale quantity exceeds source integer range",
        )
        when = instant(body["sale_ts"])
        require(
            business_date(when.replace(tzinfo=None)).isoformat() == body["business_date"],
            "BUSINESS_DATE",
            "Business date must match India sale date",
        )
        if self.settings["event_time_mode"] == "real":
            require(
                when <= self.now + timedelta(seconds=self.settings["future_tolerance_seconds"]),
                "FUTURE_EVENT",
                "Sale is future dated",
            )
        self.sales.append(node)
        ctx = body.get("source_context")
        if ctx:
            for key, kind in [
                ("product", "product"),
                ("selling_location", "store"),
                ("fulfillment_location", "store"),
                ("customer", "customer"),
                ("membership", "member"),
                ("promotion", "promotion"),
            ]:
                if ctx[key] is None:
                    continue
                child = self.child(node, ctx[key], ":context:" + key)
                action = {
                    "customer": self.customer,
                    "member": self.member,
                    "promotion": self.promotion,
                }.get(kind)
                self.checked(
                    child, lambda c=child, k=kind, a=action: a(c) if a else self.observe(k, c)
                )

    def api(self, node):
        body = node.body
        if node.table == "api_product_responses":
            cached = body.get("capture_mode") == "CACHED_RESPONSE_REPLAY"
            envelope = body.get("original_capture", {}) if cached else body
            status = (
                envelope.get("validation", {}).get("http_status")
                if cached
                else body.get("http_status")
            )
            require(status == 200, "API_HTTP", f"Product HTTP status: {status}")
            response = envelope.get("final_response") if cached else json.loads(body["body_text"])
            require(
                isinstance(response, dict) and isinstance(response.get("product"), dict),
                "API_PRODUCT",
                "Product response object is missing",
            )
            require(
                response.get("status", "success") in {"success", 1},
                "API_PRODUCT",
                "Product API returned failure",
            )
            product = response["product"]
            barcode = envelope.get("barcode") or product.get("code")
            name = product.get("product_name")
            require(
                isinstance(name, str) and bool(name.strip()),
                "PRODUCT_NAME_MISSING",
                "No product name; no synthetic replacement is inferred",
            )
            brand = product.get("brands")
            tags = product.get("categories_tags")
            catalog = {
                "barcode": barcode,
                "product_name": name.strip(),
                "brand": brand.strip() if isinstance(brand, str) and brand.strip() else None,
                "category": tags[0] if isinstance(tags, list) and tags else "UNCLASSIFIED",
                "source_record_id": node.row["_ingest_id"],
            }
            validate_record("catalog", catalog)
            self.references["catalog"].append(
                (
                    node,
                    {
                        **catalog,
                        "observed_at": iso(body.get("fetched_at") or node.row["_ingested_at"]),
                        "capture_mode": "CACHED_RESPONSE_REPLAY" if cached else "LIVE_HTTP",
                    },
                )
            )
        else:
            require(
                body.get("http_status") == 200,
                "API_HTTP",
                f"Loyalty HTTP status: {body.get('http_status')}",
            )
            response = json.loads(body["body_text"])
            require(
                isinstance(response.get("data"), list) and type(response.get("has_more")) is bool,
                "API_SCHEMA",
                "Invalid loyalty page",
            )
            require(
                len({r.get("customer_id") for r in response["data"]}) == len(response["data"]),
                "API_DUPLICATE_KEY",
                "Duplicate customer IDs in one API page",
            )
            for index, record in enumerate(response["data"]):
                customer = {
                    k: record.get(k)
                    for k in [
                        "customer_id",
                        "full_name",
                        "email",
                        "registered_at",
                        "is_active",
                        "updated_at",
                    ]
                }
                child = self.child(node, customer, f":customer:{index}")
                self.checked(child, lambda c=child: self.customer(c))
                if record.get("membership_id"):
                    member = {
                        k: record.get(k)
                        for k in [
                            "membership_id",
                            "customer_id",
                            "enrolled_at",
                            "tier",
                            "tier_effective_at",
                            "points_balance",
                            "updated_at",
                        ]
                    }
                    member["updated_at"] = max(member["tier_effective_at"], member["updated_at"])
                    child = self.child(node, member, f":membership:{index}")
                    self.checked(child, lambda c=child: self.member(c))

    def route(self, node):
        table, entity = node.table, node.row.get("_entity")
        if table.startswith("api_"):
            self.api(node)
        elif table in {"store_sale_lines", "online_sale_events"}:
            self.sale_base(node)
        elif table in {"inventory_balance_cdc", "inventory_movement_cdc"}:
            self.cdc.append(node)
        elif entity in {"products", "locations"}:
            self.observe("product" if entity == "products" else "store", node)
        elif entity == "customers":
            self.customer(node)
        elif entity == "memberships":
            self.member(node)
        elif entity == "promotions":
            self.promotion(node)
        elif entity in {"promotion_products", "inventory_policies", "suppliers"}:
            validate_record(entity, node.body)
            self.others[entity].append(node)
        elif entity in {
            "return_lines",
            "physical_counts",
            "loyalty_ledger",
            "source_control_totals",
        }:
            required = {
                "return_lines": "return_id line_no original_sale_id original_sale_line_no quantity refund_ex_tax tax_refund refund_total disposition points_reversed revision customer_id return_location_id return_channel return_ts business_date reason_code status",
                "physical_counts": "count_id line_no location_id product_id count_ts cutoff_movement_seq physical_qty count_version observed_by",
                "loyalty_ledger": "loyalty_entry_id membership_id entry_type points_delta sale_id sale_line_no return_id return_line_no rule_version posted_at",
                "source_control_totals": "selling_location_id channel business_date line_count basket_count sale_net_ex_tax",
            }[entity].split()
            require(
                set(node.body) == set(required), "SCHEMA", f"Unexpected/missing {entity} fields"
            )
            nullable = (
                {"customer_id", "sale_id", "sale_line_no", "return_id", "return_line_no"}
                if entity == "loyalty_ledger"
                else {"customer_id"}
            )
            for field in required:
                value = node.body[field]
                numbers = {
                    "line_no",
                    "original_sale_line_no",
                    "sale_line_no",
                    "return_line_no",
                    "revision",
                    "rule_version",
                    "count_version",
                    "cutoff_movement_seq",
                    "quantity",
                    "points_reversed",
                    "physical_qty",
                    "line_count",
                    "basket_count",
                    "points_delta",
                }
                require(
                    value is not None or field in nullable, "REQUIRED_FIELD", f"Missing {field}"
                )
                if isinstance(value, str):
                    require(bool(value.strip()), "REQUIRED_FIELD", f"Blank {field}")
                if value is not None and field not in numbers:
                    require(isinstance(value, str), "SCHEMA", f"{field} must be a string")
                if value is not None and field.endswith("_id"):
                    require(isinstance(value, str), "SCHEMA", f"{field} must be a string")
                if (
                    field
                    in {
                        "line_no",
                        "original_sale_line_no",
                        "sale_line_no",
                        "return_line_no",
                        "revision",
                        "rule_version",
                        "count_version",
                        "cutoff_movement_seq",
                        "quantity",
                    }
                    and value is not None
                ):
                    require(
                        type(value) is int
                        and 0
                        < value
                        <= (9223372036854775807 if field == "cutoff_movement_seq" else 2147483647),
                        "RANGE",
                        f"Invalid {field}",
                    )
                if field in {"points_reversed", "physical_qty", "line_count", "basket_count"}:
                    require(
                        type(value) is int
                        and 0
                        <= value
                        <= (9223372036854775807 if field == "points_reversed" else 2147483647),
                        "RANGE",
                        f"Invalid {field}",
                    )
                if field in {"count_ts", "return_ts", "posted_at"}:
                    instant(value)
                if field in {"refund_ex_tax", "tax_refund", "refund_total", "sale_net_ex_tax"}:
                    require(
                        isinstance(value, str) and re.fullmatch(r"\d{1,16}\.\d{2}", value),
                        "MONEY_FORMAT",
                        f"Invalid {field}",
                    )
            self.others[entity].append(node)
        elif entity == "inventory_balances":
            validate_record("inventory_balances", node.body)
        else:
            require(False, "UNSUPPORTED_ENTITY", f"Unknown entity {entity}")

    def ingest(self, bronze):
        for table, records in bronze.items():
            for record in records:
                self.counts[
                    "reference_rows_scanned"
                    if record.get("_reference_manifest")
                    else "bronze_rows_scanned"
                ] += 1
                node = self.item(table, record)
                self.checked(node, lambda n=node: self.route(n))

    def customer_events(self):
        by_customer = defaultdict(list)
        for member in self.members:
            by_customer[member.body["customer_id"]].append(member)
        for node in self.customers:
            body = dict(node.body, membership_id=None, enrolled_at=None, loyalty_tier="NONE")
            self.observe("customer", node, body, node.body["updated_at"])
        # Build one event stream from source-effective customer and membership states.
        for customer_id, timeline in list(self.events["customer"].items()):
            members = by_customer[customer_id]
            member_events = defaultdict(list)
            for node in members:
                effective = max(
                    instant(node.body["enrolled_at"]), instant(node.body["tier_effective_at"])
                )
                member_events[effective].append(node)
            merged = defaultdict(list)
            latest_customer = None
            latest_membership = None
            customer_conflict = False
            membership_conflict = False
            for when in sorted(set(timeline) | set(member_events)):
                if when in timeline:
                    candidates = timeline[when]
                    if len({canonical(v) for n, v in candidates}) != 1:
                        for n, _ in candidates:
                            self.fail(
                                n,
                                "DIMENSION_CONFLICT",
                                "Conflicting customer attributes at one effective time",
                            )
                        latest_customer = None
                        customer_conflict = True
                    else:
                        latest_customer = candidates[0]
                        customer_conflict = False
                if when in member_events:
                    candidates = member_events[when]
                    states = {
                        (n.body["membership_id"], n.body["tier"], n.body["enrolled_at"])
                        for n in candidates
                    }
                    if len(states) != 1:
                        for n in candidates:
                            self.fail(
                                n,
                                "DIMENSION_CONFLICT",
                                "Conflicting membership tier at one effective time",
                            )
                        latest_membership = None
                        membership_conflict = True
                    else:
                        latest_membership = candidates[0]
                        membership_conflict = False
                if customer_conflict or membership_conflict:
                    owner = timeline[when][0][0] if when in timeline else member_events[when][0]
                    merged[when].append((owner, None))
                elif latest_customer:
                    owner, value = latest_customer
                    value = dict(value)
                    if latest_membership:
                        m = latest_membership.body
                        value.update(
                            membership_id=m["membership_id"],
                            enrolled_at=m["enrolled_at"],
                            loyalty_tier=m["tier"],
                        )
                    merged[when].append((owner, value))
            self.events["customer"][customer_id] = merged

    def dimensions(self):
        self.customer_events()
        for name, keys in self.events.items():
            _, business_key, sk_name, tracked, type1 = DIMENSIONS[name]
            for key, timeline in keys.items():
                valid = {}
                for when, candidates in timeline.items():
                    if len({canonical(v) for _, v in candidates}) != 1:
                        for node, _ in candidates:
                            self.fail(
                                node,
                                "DIMENSION_CONFLICT",
                                f"Conflicting {name} at {when.isoformat()}",
                            )
                        valid[when] = None
                    else:
                        valid[when] = candidates[0][1]
                known = [v for _, v in sorted(valid.items()) if v is not None]
                if not known:
                    continue
                latest = known[-1]
                active = None
                for when, value in sorted(valid.items()):
                    fingerprint = digest({f: value[f] for f in tracked.split()}) if value else None
                    if active and value and active["attribute_hash"] == fingerprint:
                        continue
                    if active:
                        active.update(effective_to_utc=when, is_current=False)
                    active = None
                    if value is None:
                        continue
                    active = {
                        **value,
                        **{f: latest[f] for f in type1.split()},
                        sk_name: sk(self.config["source_epoch"], name, key, iso(when), fingerprint),
                        "effective_from_utc": when,
                        "effective_to_utc": None,
                        "is_current": True,
                        "attribute_hash": fingerprint,
                    }
                    self.dims[name][key].append(active)
                    self.out["dim_" + name].append(active)
        grouped = defaultdict(list)
        for node in self.promotions:
            grouped[(node.body["promotion_id"], node.body["rule_version"])].append(node)
        for (key, version), candidates in grouped.items():
            tracked = [
                {k: v for k, v in n.body.items() if k not in {"promotion_name", "updated_at"}}
                for n in candidates
            ]
            if len({canonical(v) for v in tracked}) != 1:
                for node in candidates:
                    self.fail(
                        node, "PROMOTION_VERSION_CONFLICT", "Rule changed without a new version"
                    )
                continue
            value = max(candidates, key=lambda n: instant(n.body["updated_at"])).body
            result = {
                **value,
                "promotion_sk": sk(self.config["source_epoch"], "promotion", key, version),
                "effective_from_utc": instant(value["valid_from"]),
                "effective_to_utc": instant(value["valid_to"]),
                "is_current": True,
                "attribute_hash": digest(tracked[0]),
            }
            self.dims["promotion"][key].append(result)
            self.out["dim_promotion"].append(result)
        for key, versions in self.dims["promotion"].items():
            latest = max(v["rule_version"] for v in versions)
            for value in versions:
                value["is_current"] = value["rule_version"] == latest
        for name, fields in [
            (
                "customer",
                {
                    "customer_sk": 0,
                    "customer_id": None,
                    "full_name": "ANONYMOUS",
                    "loyalty_tier": "NONE",
                    "is_active": True,
                },
            ),
            (
                "promotion",
                {"promotion_sk": 0, "promotion_id": None, "promotion_name": "NO PROMOTION"},
            ),
        ]:
            self.out["dim_" + name].append(
                {
                    **fields,
                    "effective_from_utc": MIN_TIME,
                    "effective_to_utc": None,
                    "is_current": True,
                    "attribute_hash": digest(fields),
                }
            )
        self.out["dim_channel"] = [
            {"channel_sk": 1, "channel_code": "STORE"},
            {"channel_sk": 2, "channel_code": "ONLINE"},
        ]
        self.eligibility = set()
        for node in self.others["promotion_products"]:

            def add(n=node):
                p = self.promotion_version(n.body["promotion_id"], n.body["rule_version"])
                require(
                    n.body["product_id"] in self.dims["product"],
                    "MISSING_REFERENCE",
                    "Eligibility product is not conformed",
                )
                self.eligibility.add((p["promotion_sk"], n.body["product_id"]))

            self.checked(node, add)
        self.out["promotion_eligibility"] = [
            {"promotion_sk": p, "product_id": k} for p, k in sorted(self.eligibility)
        ]
        for _, versions in self.dims["customer"].items():
            for row in versions:
                require(
                    row["effective_to_utc"] is None
                    or row["effective_from_utc"] < row["effective_to_utc"],
                    "SCD_INTERVAL",
                    "Overlapping/empty customer interval",
                )
        members = defaultdict(list)
        for node in self.members:
            if not self.outcomes[node.uid][0]:
                members[node.body["membership_id"]].append(node)
        for key, candidates in members.items():
            if candidates[0].body["customer_id"] not in self.dims["customer"]:
                for node in candidates:
                    self.fail(node, "MISSING_REFERENCE", "Membership customer has not arrived")
                continue
            chosen = max(
                candidates,
                key=lambda n: (
                    n.row["_source_type"] == "api",
                    instant(n.row["_ingested_at"]),
                    n.uid,
                ),
            )
            self.out["customer_membership"].append(
                {**chosen.body, "observed_at": chosen.row["_ingested_at"]}
            )
        catalog = defaultdict(list)
        for node, value in self.references["catalog"]:
            catalog[value["barcode"]].append((node, value))
        for _, candidates in catalog.items():
            node, value = max(
                candidates, key=lambda pair: (instant(pair[1]["observed_at"]), pair[0].uid)
            )
            self.out["product_catalog"].append(
                {**value, "source_ingest_id": node.row["_ingest_id"]}
            )

    def resolve(self, dimension, key, when):
        if key is None and dimension in {"customer", "promotion"}:
            return self.out["dim_" + dimension][-1]
        when = instant(when)
        found = [
            v
            for v in self.dims[dimension].get(key, [])
            if v["effective_from_utc"] <= when
            and (v["effective_to_utc"] is None or when < v["effective_to_utc"])
        ]
        if len(found) != 1:
            raise Gate("MISSING_REFERENCE", f"No unambiguous {dimension} {key} at {iso(when)}")
        return found[0]

    def promotion_version(self, key, version):
        found = [v for v in self.dims["promotion"].get(key, []) if v["rule_version"] == version]
        require(len(found) == 1, "MISSING_REFERENCE", f"Unknown promotion {key} version {version}")
        return found[0]

    def sales_facts(self):
        # Validate daily controls per delivered batch, before deduplication.
        controls = defaultdict(list)
        for node in self.others["source_control_totals"]:
            controls[node.row["_batch_id"]].append(node)
        if self.settings.get("require_batch_controls", False):
            for node in self.sales:
                if node.table == "store_sale_lines" and node.row["_batch_id"] not in controls:
                    self.fail(
                        node,
                        "BATCH_CONTROL_REQUIRED",
                        "Daily POS delivery is missing its control totals",
                    )
        for batch_id, totals in controls.items():
            lines = [
                n
                for n in self.sales
                if n.row["_batch_id"] == batch_id and n.body["channel"] == "STORE"
            ]
            for total in totals:
                b = total.body
                selected = [
                    n
                    for n in lines
                    if n.body["selling_location_id"] == b.get("selling_location_id")
                    and n.body["business_date"] == b.get("business_date")
                ]
                try:
                    require(
                        len(selected) == b["line_count"]
                        and len({n.body["sale_id"] for n in selected}) == b["basket_count"]
                        and sum(
                            (Decimal(n.body["net_amount_ex_tax"]) for n in selected), Decimal(0)
                        )
                        == Decimal(b["sale_net_ex_tax"]),
                        "BATCH_CONTROL",
                        "Delivered batch does not reconcile with its control totals",
                    )
                except (ValueError, KeyError, TypeError) as error:
                    self.fail(total, "BATCH_CONTROL", str(error))
                    for node in selected:
                        self.fail(node, "BATCH_CONTROL", str(error))
        invalid_controls = {
            n.row["_batch_id"]
            for n in self.items.values()
            if n.row.get("_entity") == "source_control_totals" and self.outcomes[n.uid][0]
        }
        for node in self.sales:
            if node.table == "store_sale_lines" and node.row["_batch_id"] in invalid_controls:
                self.fail(
                    node, "BATCH_CONTROL", "A control record in this delivery failed validation"
                )
        keys = defaultdict(list)
        for node in self.sales:
            if not self.outcomes[node.uid][0]:
                keys[(node.body["sale_id"], node.body["line_no"])].append(node)
        winners = []
        for key, candidates in keys.items():
            revision = max(n.body["revision"] for n in candidates)
            current = [n for n in candidates if n.body["revision"] == revision]
            signatures = {
                canonical(
                    {
                        k: v
                        for k, v in n.body.items()
                        if k not in {"source_context", "schema_version"}
                    }
                )
                for n in current
            }
            if len(signatures) > 1:
                for node in current:
                    self.fail(
                        node,
                        "SALE_REVISION_CONFLICT",
                        "Different business values share one sale line/revision",
                    )
                continue
            winner = max(current, key=lambda n: (n.body["schema_version"], n.uid))
            winners.append(winner)
            self.aliases[winner.uid].extend(n for n in current if n.uid != winner.uid)
            self.counts["duplicate_sale_observations"] += len(candidates) - 1
        baskets = defaultdict(list)
        for node in winners:
            baskets[node.body["sale_id"]].append(node)
        for _, lines in baskets.items():
            headers = {
                (
                    n.body["sale_line_count"],
                    n.body["channel"],
                    n.body["selling_location_id"],
                    n.body["customer_id"],
                    n.body["sale_ts"],
                    n.body["currency"],
                )
                for n in lines
            }
            if len(headers) != 1 or len(lines) != lines[0].body["sale_line_count"]:
                for node in lines:
                    self.fail(
                        node,
                        "INCOMPLETE_BASKET",
                        "Awaiting all consistent product lines in the basket",
                    )
                continue
            pending = []
            for node in lines:

                def project(n=node):
                    b = n.body
                    product = self.resolve("product", b["product_id"], b["sale_ts"])
                    selling = self.resolve("store", b["selling_location_id"], b["sale_ts"])
                    stock = self.resolve("store", b["fulfillment_location_id"], b["sale_ts"])
                    customer = self.resolve("customer", b["customer_id"], b["sale_ts"])
                    require(
                        customer.get("is_active", True),
                        "INACTIVE_REFERENCE",
                        "Customer was inactive at sale time",
                    )
                    require(
                        stock["location_type"]
                        == ("STORE" if b["channel"] == "STORE" else "WAREHOUSE"),
                        "CHANNEL_LOCATION",
                        "Wrong stock location type for the channel",
                    )
                    require(
                        product["is_active"] and selling["is_active"] and stock["is_active"],
                        "INACTIVE_REFERENCE",
                        "Inactive product/location at sale time",
                    )
                    enrolled = customer.get("membership_id") and instant(
                        customer["enrolled_at"]
                    ) <= instant(b["sale_ts"])
                    expected_points = int(Decimal(b["net_amount_ex_tax"]) // 10) if enrolled else 0
                    require(
                        b["points_earned"] == expected_points,
                        "LOYALTY_POINTS",
                        "Earned points do not match source eligibility/rule",
                    )
                    promo = self.resolve("promotion", None, b["sale_ts"])
                    if b["promotion_id"]:
                        promo = self.promotion_version(
                            b["promotion_id"], b["promotion_rule_version"]
                        )
                        require(
                            promo["effective_from_utc"]
                            <= instant(b["sale_ts"])
                            < promo["effective_to_utc"]
                            and promo["status"] == "ACTIVE"
                            and promo["eligible_channel"] in {"ALL", b["channel"]}
                            and Decimal(b["gross_amount"]) >= Decimal(promo["minimum_line_gross"]),
                            "PROMOTION_ELIGIBILITY",
                            "Promotion date/channel/minimum is invalid",
                        )
                        require(
                            (promo["promotion_sk"], b["product_id"]) in self.eligibility,
                            "MISSING_REFERENCE",
                            "Promotion product eligibility has not arrived",
                        )
                        discount = (
                            Decimal(b["gross_amount"]) * Decimal(promo["discount_pct"]) / 100
                        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                        if promo["maximum_line_discount"] is not None:
                            discount = min(discount, Decimal(promo["maximum_line_discount"]))
                        require(
                            discount == Decimal(b["discount_amount"]),
                            "PROMOTION_DISCOUNT",
                            "Discount does not match the frozen rule version",
                        )
                    pending.append(
                        {
                            **b,
                            "sale_line_sk": sk(
                                self.config["source_epoch"], "sale", b["sale_id"], b["line_no"]
                            ),
                            "channel_sk": 1 if b["channel"] == "STORE" else 2,
                            "selling_store_sk": selling["store_sk"],
                            "fulfillment_store_sk": stock["store_sk"],
                            "product_sk": product["product_sk"],
                            "customer_sk": customer["customer_sk"],
                            "promotion_sk": promo["promotion_sk"],
                            "date_sk": int(b["business_date"].replace("-", "")),
                            "unit_cost_at_sale": b.get("source_context", {})
                            .get("product", {})
                            .get("unit_cost"),
                            "source_ingest_id": n.row["_ingest_id"],
                        }
                    )

                self.checked(node, project)
            if len(pending) == len(lines):
                self.out["fact_sales"].extend(pending)
            else:
                for node in lines:
                    if not self.outcomes[node.uid][0]:
                        self.fail(
                            node,
                            "BASKET_DEPENDENCY",
                            "Another line in this basket failed the quality gate",
                        )

    def cdc_body(self, node):
        b = node.body
        require(
            b.get("record_kind") in {"SNAPSHOT", "CHANGE"}, "CDC_SCHEMA", "Unknown CDC record kind"
        )
        raw = b["raw_payload"]
        require(isinstance(raw, dict), "CDC_SCHEMA", "CDC payload must be an object")
        require(
            isinstance(b.get("record_id"), str) and re.fullmatch(r"[0-9a-f]{64}", b["record_id"]),
            "CDC_SCHEMA",
            "Invalid source CDC record ID",
        )
        kind = b["capture_instance"]
        require(
            kind in {"dbo_inventory_balance", "dbo_inventory_movement"},
            "CDC_SCHEMA",
            "Unknown capture instance",
        )
        expected = (
            "inventory_balance_cdc" if kind == "dbo_inventory_balance" else "inventory_movement_cdc"
        )
        require(node.table == expected, "CDC_ROUTING", "Capture instance landed in the wrong table")
        lsn = b["snapshot_boundary_lsn"] if b["record_kind"] == "SNAPSHOT" else raw["__$start_lsn"]
        require(
            isinstance(lsn, str) and re.fullmatch(r"0x[0-9a-fA-F]{20}", lsn),
            "CDC_SEQUENCE",
            "Invalid LSN",
        )
        op = 0 if b["record_kind"] == "SNAPSHOT" else raw["__$operation"]
        require(type(op) is int and op in {0, 1, 2, 3, 4}, "CDC_OPERATION", "Unknown CDC operation")
        seq = "0x" + "0" * 20 if op == 0 else raw["__$seqval"]
        require(
            isinstance(seq, str) and re.fullmatch(r"0x[0-9a-fA-F]{20}", seq),
            "CDC_SEQUENCE",
            "Invalid sequence value",
        )
        return raw, lsn.lower(), seq.lower(), op

    def inventory(self):
        unique = defaultdict(list)
        for node in self.cdc:
            self.checked(node, lambda n=node: self.cdc_body(n))
            if not self.outcomes[node.uid][0]:
                unique[node.body["record_id"]].append(node)
        nodes = []
        for _, copies in unique.items():
            if len({canonical(n.body) for n in copies}) != 1:
                for node in copies:
                    self.fail(node, "CDC_ID_CONFLICT", "Different payloads share one CDC identity")
            else:
                nodes.append(copies[0])
                self.aliases[copies[0].uid].extend(copies[1:])
                self.counts["duplicate_cdc_observations"] += len(copies) - 1
        movements = defaultdict(list)
        balances = defaultdict(list)
        for node in nodes:

            def parse(n=node):
                raw, lsn, seq, op = self.cdc_body(n)
                if n.table == "inventory_movement_cdc":
                    for field in ["movement_id", "location_id", "product_id"]:
                        require(
                            isinstance(raw.get(field), str) and raw[field].strip(),
                            "SCHEMA",
                            f"Invalid movement {field}",
                        )
                    require(
                        isinstance(raw.get("unit_cost"), str)
                        and re.fullmatch(r"\d{1,14}\.\d{4}", raw["unit_cost"]),
                        "SCHEMA",
                        "Movement cost must have four decimal places",
                    )
                    allowed = set(
                        "movement_id location_id product_id movement_seq effective_ts movement_type signed_qty unit_cost sale_id sale_line_no return_id return_line_no receipt_id receipt_line_no transfer_id adjustment_reason created_at source_commit_time_raw".split()
                    )
                    require(
                        not {k for k in raw if k not in allowed and not k.startswith("__$")},
                        "SCHEMA",
                        "Unexpected movement columns",
                    )
                    require(
                        op in {0, 2},
                        "IMMUTABLE_MOVEMENT",
                        "Movement ledger rows must be append-only",
                    )
                    require(
                        type(raw["movement_seq"]) is int
                        and 1 <= raw["movement_seq"] <= 9223372036854775807
                        and type(raw["signed_qty"]) is int
                        and -2147483648 <= raw["signed_qty"] <= 2147483647,
                        "MOVEMENT_RANGE",
                        "Invalid movement sequence or quantity",
                    )
                    require(
                        raw["movement_type"]
                        in {
                            "OPENING",
                            "SALE_ISSUE",
                            "SELLABLE_RETURN",
                            "GOODS_RECEIPT",
                            "TRANSFER_IN",
                            "TRANSFER_OUT",
                            "ADJUSTMENT",
                        },
                        "MOVEMENT_TYPE",
                        "Unknown movement type",
                    )
                    if raw["movement_type"] in {"SALE_ISSUE", "TRANSFER_OUT"}:
                        require(raw["signed_qty"] < 0, "MOVEMENT_SIGN", "Issue must reduce stock")
                    elif raw["movement_type"] != "ADJUSTMENT":
                        require(
                            raw["signed_qty"] >= 0,
                            "MOVEMENT_SIGN",
                            "Receipt/opening must not reduce stock",
                        )
                    require(
                        Decimal(raw["unit_cost"]).is_finite()
                        and 0 <= Decimal(raw["unit_cost"]) <= Decimal("99999999999999.9999"),
                        "MOVEMENT_RANGE",
                        "Invalid unit cost",
                    )
                    self.resolve("product", raw["product_id"], raw["effective_ts"])
                    self.resolve("store", raw["location_id"], raw["effective_ts"])
                    movements[raw["movement_id"]].append((n, raw))
                else:
                    payload = {
                        k: v
                        for k, v in raw.items()
                        if not k.startswith("__$")
                        and k not in {"row_version", "source_commit_time_raw"}
                    }
                    validate_record("inventory_balances", payload)
                    require(
                        all(0 <= payload[k] <= 2147483647 for k in ["on_hand_qty", "reserved_qty"]),
                        "STOCK_RANGE",
                        "Stock exceeds SQL integer range",
                    )
                    require(
                        payload["reserved_qty"] <= payload["on_hand_qty"],
                        "STOCK_RANGE",
                        "Reserved quantity exceeds stock",
                    )
                    self.resolve("product", raw["product_id"], raw["updated_at"])
                    self.resolve("store", raw["location_id"], raw["updated_at"])
                    balances[(raw["location_id"], raw["product_id"])].append((n, raw, lsn, seq, op))

            self.checked(node, parse)
        self.moves = defaultdict(list)
        for _, observations in movements.items():
            signatures = {
                canonical(
                    {
                        k: v
                        for k, v in b.items()
                        if not k.startswith("__$") and k != "source_commit_time_raw"
                    }
                )
                for n, b in observations
            }
            if len(signatures) != 1:
                for node, _ in observations:
                    self.fail(
                        node, "MOVEMENT_CONFLICT", "Immutable movement business values changed"
                    )
                continue
            node, body = min(
                observations,
                key=lambda item: (
                    item[0].body.get("snapshot_boundary_lsn", item[1].get("__$start_lsn", "")),
                    item[0].body["record_id"],
                ),
            )
            self.moves[(body["location_id"], body["product_id"])].append((node, body))
        for key, entries in list(self.moves.items()):
            entries.sort(key=lambda pair: pair[1]["movement_seq"])
            sequence = [b["movement_seq"] for n, b in entries]
            valid = []
            blocked = False
            running_quantity = 0
            for index, (node, body) in enumerate(entries, 1):
                if (
                    blocked
                    or body["movement_seq"] != index
                    or sequence.count(body["movement_seq"]) != 1
                ):
                    blocked = True
                    self.fail(
                        node,
                        "MOVEMENT_SEQUENCE_GAP",
                        "Awaiting a complete, unique movement sequence from opening",
                    )
                    continue
                if running_quantity + body["signed_qty"] < 0:
                    self.fail(
                        node, "MOVEMENT_NEGATIVE_STOCK", "Movement prefix would make stock negative"
                    )
                    blocked = True
                    continue
                running_quantity += body["signed_qty"]
                valid.append((node, body))
                store = self.resolve("store", body["location_id"], body["effective_ts"])
                product = self.resolve("product", body["product_id"], body["effective_ts"])
                self.out["inventory_movements"].append(
                    {
                        **body,
                        "store_sk": store["store_sk"],
                        "product_sk": product["product_sk"],
                        "date_sk": date_sk(
                            business_date(instant(body["effective_ts"]).replace(tzinfo=None))
                        ),
                        "source_record_id": node.body["record_id"],
                    }
                )
            self.moves[key] = valid
        for key, entries in balances.items():
            entries.sort(key=lambda e: (e[2], e[3], e[4]))
            # Process all retained images. A later consistent snapshot repairs
            # current state without hiding previously accepted before/after rows.
            states = entries
            paired = defaultdict(dict)
            for entry in states:
                if entry[4] in {3, 4}:
                    paired[(entry[2], entry[3])][entry[4]] = entry
            current = None
            for entry in states:
                node, raw, lsn, seq, op = entry
                try:
                    if op in {3, 4}:
                        pair = paired[(lsn, seq)]
                        require(
                            set(pair) == {3, 4},
                            "CDC_UPDATE_PAIR",
                            "Awaiting both before and after images",
                        )
                        if op == 3:
                            require(
                                current is not None,
                                "CDC_BASE_MISSING",
                                "An update requires its earlier state/snapshot",
                            )
                            require(
                                all(
                                    raw[k] == current[k]
                                    for k in [
                                        "on_hand_qty",
                                        "reserved_qty",
                                        "unit_cost",
                                        "last_movement_seq",
                                    ]
                                ),
                                "CDC_STATE_GAP",
                                "Before image does not match previous accepted state",
                            )
                        else:
                            require(
                                not self.outcomes[pair[3][0].uid][0],
                                "CDC_STATE_GAP",
                                "Before image failed validation",
                            )
                    if op in {0, 2, 4}:
                        if op == 2:
                            require(
                                current is None or current["is_deleted"],
                                "CDC_INSERT",
                                "INSERT conflicts with an existing active inventory row",
                            )
                        ledger = [
                            b
                            for n, b in self.moves.get(key, [])
                            if b["movement_seq"] <= raw["last_movement_seq"]
                        ]
                        require(
                            len(ledger) == raw["last_movement_seq"]
                            and sum(b["signed_qty"] for b in ledger) == raw["on_hand_qty"],
                            "STOCK_LEDGER_GAP",
                            "Balance awaits matching complete movement history",
                        )
                        current = {
                            **raw,
                            "is_deleted": False,
                            "source_lsn": lsn,
                            "source_record_id": node.body["record_id"],
                        }
                    elif op == 1:
                        require(
                            current is not None and raw["on_hand_qty"] == 0,
                            "CDC_DELETE",
                            "Deletion needs an existing zero-stock state",
                        )
                        require(
                            all(
                                raw[k] == current[k]
                                for k in [
                                    "on_hand_qty",
                                    "reserved_qty",
                                    "unit_cost",
                                    "last_movement_seq",
                                ]
                            ),
                            "CDC_DELETE",
                            "Delete image differs from current accepted state",
                        )
                        current = {
                            **raw,
                            "is_deleted": True,
                            "source_lsn": lsn,
                            "source_record_id": node.body["record_id"],
                        }
                    self.out["inventory_history"].append(
                        {
                            **raw,
                            "source_record_id": node.body["record_id"],
                            "record_kind": node.body["record_kind"],
                            "operation": op,
                            "source_lsn": lsn,
                            "seqval": seq,
                            "source_updated_at": raw["updated_at"],
                        }
                    )
                except Gate as error:
                    self.fail(node, error.rule, str(error))
            if current:
                self.out["inventory_current"].append(
                    {
                        **current,
                        "location_id": key[0],
                        "product_id": key[1],
                        "available_qty": current["on_hand_qty"] - current["reserved_qty"],
                        "source_updated_at": current["updated_at"],
                    }
                )
        suppliers = {n.body["supplier_id"] for n in self.others["suppliers"]}
        policies = defaultdict(list)
        for node in self.others["inventory_policies"]:

            def policy(n=node):
                b = n.body
                require(
                    b["product_id"] in self.dims["product"]
                    and b["location_id"] in self.dims["store"]
                    and b["preferred_supplier_id"] in suppliers,
                    "MISSING_REFERENCE",
                    "Policy reference has not arrived",
                )
                policies[(b["location_id"], b["product_id"])].append(n)

            self.checked(node, policy)
        for _, observations in policies.items():
            self.out["inventory_policies"].append(
                max(observations, key=lambda n: (instant(n.body["updated_at"]), n.uid)).body
            )

    def counts_and_snapshots(self):
        for node in self.others["physical_counts"]:

            def count(n=node):
                b = n.body
                require(
                    type(b["physical_qty"]) is int
                    and b["physical_qty"] >= 0
                    and type(b["cutoff_movement_seq"]) is int
                    and b["cutoff_movement_seq"] >= 1,
                    "COUNT_RANGE",
                    "Invalid physical count or cutoff",
                )
                entries = [
                    raw
                    for owner, raw in self.moves.get((b["location_id"], b["product_id"]), [])
                    if raw["movement_seq"] <= b["cutoff_movement_seq"]
                ]
                require(
                    len(entries) == b["cutoff_movement_seq"],
                    "MISSING_REFERENCE",
                    "Count cutoff movement is unavailable",
                )
                book = sum(m["signed_qty"] for m in entries)
                self.out["inventory_counts"].append(
                    {**b, "book_qty": book, "variance_qty": b["physical_qty"] - book}
                )

            self.checked(node, count)
        self.out["inventory_counts"] = self.unique_rows(
            self.out["inventory_counts"], ["count_id", "line_no"], "count_version"
        )
        dates = [instant(m["effective_ts"]) for pairs in self.moves.values() for n, m in pairs]
        dates.extend(instant(c["count_ts"]) for c in self.out["inventory_counts"])
        if not dates:
            return
        self.as_of = max(dates) if self.settings["event_time_mode"] == "simulation" else self.now
        last_day = self.as_of.astimezone(IST).date() - timedelta(days=1)
        first_day = min(dates).astimezone(IST).date()
        costs_by_key = defaultdict(list)
        for record in self.out["inventory_history"]:
            if record["operation"] in {0, 2, 4}:
                costs_by_key[(record["location_id"], record["product_id"])].append(record)
        counts_by_key = defaultdict(list)
        for record in self.out["inventory_counts"]:
            counts_by_key[(record["location_id"], record["product_id"])].append(record)
        for key, pairs in self.moves.items():
            day = first_day
            while day <= last_day:
                cutoff = datetime.combine(day + timedelta(days=1), time(), IST).astimezone(UTC)
                eligible = [m for n, m in pairs if instant(m["effective_ts"]) < cutoff]
                if eligible:
                    quantity = sum(m["signed_qty"] for m in eligible)
                    require(
                        quantity >= 0,
                        "HISTORICAL_STOCK",
                        "A historical closing balance is negative",
                    )
                    location = self.resolve("store", key[0], cutoff - timedelta(microseconds=1))
                    product = self.resolve("product", key[1], cutoff - timedelta(microseconds=1))
                    costs = [
                        b for b in costs_by_key[key] if instant(b["source_updated_at"]) < cutoff
                    ]
                    cost = (
                        max(
                            costs, key=lambda b: (instant(b["source_updated_at"]), b["source_lsn"])
                        )["unit_cost"]
                        if costs
                        else eligible[0]["unit_cost"]
                    )
                    counts = [
                        c
                        for c in counts_by_key[key]
                        if instant(c["count_ts"]).astimezone(IST).date() == day
                    ]
                    count = max(counts, key=lambda c: instant(c["count_ts"])) if counts else {}
                    self.out["fact_inventory"].append(
                        {
                            "inventory_snapshot_sk": sk(
                                self.config["source_epoch"], "inventory", *key, day.isoformat()
                            ),
                            "location_id": key[0],
                            "product_id": key[1],
                            "store_sk": location["store_sk"],
                            "product_sk": product["product_sk"],
                            "date_sk": date_sk(day),
                            "snapshot_ts": cutoff,
                            "on_hand_qty": quantity,
                            "unit_cost": cost,
                            "inventory_value": (quantity * Decimal(cost)).quantize(
                                Decimal("0.01"), rounding=ROUND_HALF_UP
                            ),
                            "book_qty_at_count": count.get("book_qty"),
                            "physical_qty": count.get("physical_qty"),
                            "variance_qty": count.get("variance_qty"),
                            "count_id": count.get("count_id"),
                        }
                    )
                day += timedelta(days=1)

    @staticmethod
    def unique_rows(rows, keys, revision=None):
        result = {}
        for row in rows:
            key = tuple(row[k] for k in keys)
            if key not in result or (revision and row[revision] > result[key][revision]):
                result[key] = row
        return list(result.values())

    def returns_and_loyalty(self):
        sales = {(b["sale_id"], b["line_no"]): b for b in self.out["fact_sales"]}
        by_sale = defaultdict(list)
        for node in self.others["return_lines"]:

            def validate(n=node):
                b = n.body
                key = (b["original_sale_id"], b["original_sale_line_no"])
                require(
                    key in sales,
                    "MISSING_ORIGINAL_SALE",
                    "Return awaits its accepted original sale",
                )
                original = sales[key]
                require(
                    type(b["quantity"]) is int
                    and b["quantity"] > 0
                    and type(b["points_reversed"]) is int
                    and b["points_reversed"] >= 0,
                    "RETURN_RANGE",
                    "Invalid return quantity/points",
                )
                require(
                    b["disposition"] in {"SELLABLE", "DAMAGED"} and b["status"] == "ACCEPTED",
                    "RETURN_STATUS",
                    "Invalid return disposition/status",
                )
                require(
                    instant(original["sale_ts"])
                    <= instant(b["return_ts"])
                    <= instant(original["sale_ts"]) + timedelta(days=30),
                    "RETURN_WINDOW",
                    "Return outside original 30-day window",
                )
                require(
                    b["customer_id"] == original["customer_id"],
                    "RETURN_CUSTOMER",
                    "Return customer differs from original sale",
                )
                require(
                    Decimal(b["refund_total"])
                    == Decimal(b["refund_ex_tax"]) + Decimal(b["tax_refund"]),
                    "RETURN_AMOUNT",
                    "Return amount does not reconcile",
                )
                require(
                    all(
                        Decimal(b[k]) >= 0 for k in ["refund_total", "refund_ex_tax", "tax_refund"]
                    ),
                    "RETURN_AMOUNT",
                    "Refund amounts must be nonnegative",
                )
                by_sale[key].append(n)

            self.checked(node, validate)
        for key, observations in by_sale.items():
            candidates = defaultdict(list)
            for n in observations:
                candidates[(n.body["return_id"], n.body["line_no"])].append(n)
            winners = []
            for _, copies in candidates.items():
                revision = max(n.body["revision"] for n in copies)
                latest = [n for n in copies if n.body["revision"] == revision]
                if len({canonical(n.body) for n in latest}) > 1:
                    for n in latest:
                        self.fail(n, "RETURN_REVISION_CONFLICT", "Conflicting return revision")
                else:
                    winners.append(latest[0])
                    self.aliases[latest[0].uid].extend(latest[1:])
            original = sales[key]
            qty = sum(n.body["quantity"] for n in winners)
            expected_net = (
                Decimal(original["net_amount_ex_tax"]) * Decimal(qty) / original["quantity"]
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            expected_tax = (
                Decimal(original["tax_amount"]) * Decimal(qty) / original["quantity"]
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            valid = (
                qty <= original["quantity"]
                and sum(Decimal(n.body["refund_ex_tax"]) for n in winners) == expected_net
                and sum(Decimal(n.body["tax_refund"]) for n in winners) == expected_tax
                and sum(n.body["points_reversed"] for n in winners)
                == original["points_earned"] * qty // original["quantity"]
            )
            for node in winners:

                def project(n=node):
                    require(
                        valid,
                        "RETURN_CUMULATIVE",
                        "Cumulative return quantity/refund/points does not match original sale",
                    )
                    b = n.body
                    store = self.resolve("store", b["return_location_id"], b["return_ts"])
                    require(
                        b["return_channel"] in {"STORE", "ONLINE"}
                        and store["location_type"]
                        == ("STORE" if b["return_channel"] == "STORE" else "WAREHOUSE"),
                        "RETURN_CHANNEL",
                        "Return location and channel differ",
                    )
                    require(
                        business_date(instant(b["return_ts"]).replace(tzinfo=None)).isoformat()
                        == b["business_date"],
                        "RETURN_DATE",
                        "Return business date does not match India time",
                    )
                    customer = self.resolve("customer", b["customer_id"], b["return_ts"])
                    self.out["fact_returns"].append(
                        {
                            **b,
                            "return_line_sk": sk(
                                self.config["source_epoch"], "return", b["return_id"], b["line_no"]
                            ),
                            "original_sale_line_sk": original["sale_line_sk"],
                            "return_store_sk": store["store_sk"],
                            "original_selling_store_sk": original["selling_store_sk"],
                            "product_sk": original["product_sk"],
                            "customer_sk": customer["customer_sk"],
                            "promotion_sk": original["promotion_sk"],
                            "channel_sk": 1 if b["return_channel"] == "STORE" else 2,
                            "date_sk": int(b["business_date"].replace("-", "")),
                            "source_ingest_id": n.row["_ingest_id"],
                        }
                    )

                self.checked(node, project)
        returns = {(b["return_id"], b["line_no"]): b for b in self.out["fact_returns"]}
        members = {b["membership_id"]: b for b in self.out["customer_membership"]}
        ledger = {}
        ledger_owners = defaultdict(list)
        blocked_postings = set()
        for node in self.others["loyalty_ledger"]:

            def posting(n=node):
                b = n.body
                require(
                    b["membership_id"] in members, "MISSING_REFERENCE", "Unknown ledger membership"
                )
                member = members[b["membership_id"]]
                customer = self.resolve("customer", member["customer_id"], b["posted_at"])
                sale = sales.get((b["sale_id"], b["sale_line_no"]))
                returned = returns.get((b["return_id"], b["return_line_no"]))
                require(
                    b["entry_type"] in {"EARN", "REVERSAL"} and type(b["points_delta"]) is int,
                    "LOYALTY_ENTRY",
                    "Invalid loyalty entry",
                )
                expected = (
                    sale["points_earned"]
                    if sale and b["entry_type"] == "EARN"
                    else -returned["points_reversed"]
                    if returned and b["entry_type"] == "REVERSAL"
                    else None
                )
                require(
                    b["loyalty_entry_id"] not in blocked_postings,
                    "LOYALTY_CONFLICT",
                    "Conflicting immutable posting",
                )
                require(
                    expected is not None,
                    "MISSING_PARENT_SALE",
                    "Loyalty posting awaits its sales/return delivery",
                )
                require(
                    b["points_delta"] == expected,
                    "LOYALTY_ENTRY",
                    "Posting differs from original earned/reversed points",
                )
                require(
                    b["rule_version"] == 1 and b["points_delta"] != 0,
                    "LOYALTY_ENTRY",
                    "Unsupported rule version or zero posting",
                )
                owner = (
                    sale["customer_id"]
                    if sale and b["entry_type"] == "EARN"
                    else returned.get("customer_id")
                    if returned
                    else None
                )
                require(
                    owner == member["customer_id"],
                    "LOYALTY_CUSTOMER",
                    "Posting belongs to another customer's purchase",
                )
                row = {
                    **b,
                    "customer_sk": customer["customer_sk"],
                    "sale_line_sk": sale["sale_line_sk"] if sale else None,
                    "return_line_sk": returned["return_line_sk"] if returned else None,
                    "date_sk": date_sk(business_date(instant(b["posted_at"]).replace(tzinfo=None))),
                }
                if b["loyalty_entry_id"] in ledger:
                    if canonical(row) != canonical(ledger[b["loyalty_entry_id"]]):
                        blocked_postings.add(b["loyalty_entry_id"])
                        del ledger[b["loyalty_entry_id"]]
                        for previous in ledger_owners[b["loyalty_entry_id"]]:
                            self.fail(
                                previous, "LOYALTY_CONFLICT", "Immutable loyalty posting changed"
                            )
                        raise Gate("LOYALTY_CONFLICT", "Immutable loyalty posting changed")
                ledger_owners[b["loyalty_entry_id"]].append(n)
                ledger[b["loyalty_entry_id"]] = row

            self.checked(node, posting)
        self.out["loyalty_ledger"] = list(ledger.values())

    def finish(self):
        self.dimensions()
        self.sales_facts()
        self.inventory()
        self.counts_and_snapshots()
        self.returns_and_loyalty()
        last_movement = {
            key: max((m["movement_seq"] for n, m in values), default=0)
            for key, values in self.moves.items()
        }
        current_sequences = {
            (r["location_id"], r["product_id"]): r["last_movement_seq"]
            for r in self.out["inventory_current"]
        }
        self.counts["inventory_keys_awaiting_balance_cdc"] = sum(
            seq > current_sequences.get(key, 0) for key, seq in last_movement.items()
        )
        for owner, aliases in self.aliases.items():
            if self.outcomes[owner][0]:
                for alias in aliases:
                    self.outcomes[alias.uid] = self.outcomes[owner]
        dates = set()
        for name in [
            "fact_sales",
            "fact_returns",
            "inventory_movements",
            "fact_inventory",
            "loyalty_ledger",
        ]:
            for row in self.out[name]:
                dates.add(row["date_sk"])
        dates = {datetime(d // 10000, d // 100 % 100, d % 100).date() for d in dates}
        self.out["dim_date"] = [
            {
                "date_sk": date_sk(d),
                "calendar_date": d,
                "year": d.year,
                "month": d.month,
                "day": d.day,
                "day_of_week": d.isoweekday(),
            }
            for d in sorted(dates)
        ]
        self.counts.update(
            logical_records_checked=len(self.items),
            qualified_records=sum(rule is None for rule, reason in self.outcomes.values()),
            failed_records=sum(rule is not None for rule, reason in self.outcomes.values()),
        )
        # Deterministic keys are collision checked before any publication occurs.
        for table, key in [
            ("dim_product", "product_sk"),
            ("dim_store", "store_sk"),
            ("dim_customer", "customer_sk"),
            ("dim_promotion", "promotion_sk"),
            ("fact_sales", "sale_line_sk"),
            ("fact_returns", "return_line_sk"),
            ("fact_inventory", "inventory_snapshot_sk"),
        ]:
            require(
                len({r[key] for r in self.out[table]}) == len(self.out[table]),
                "SURROGATE_COLLISION",
                f"Duplicate deterministic key in {table}",
            )
        return self.out
