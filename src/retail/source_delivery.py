"""Bounded batch, online-outbox and genuine native-CDC deliveries."""

import hashlib
import json
import re
from collections import defaultdict
from datetime import date
from decimal import Decimal

from retail.delivery import json_line, publish, publish_atomic
from retail.sources import CAPTURE_INSTANCES, wire_value
from retail.validation import ContractError, validate_record


def event_id(config, sale_id, line_no, revision):
    identity = [config["source_system"], config["source_epoch"], sale_id, line_no, revision]
    return hashlib.sha256(json_line(identity).encode("utf-8")).hexdigest()


def sale_event(row, config):
    body = {key: wire_value(value) for key, value in row.items()}
    body.update(
        schema_version=2 if "source_context" in body else 1,
        source_system=config["source_system"],
        source_epoch=config["source_epoch"],
        event_type="SALE",
        event_id=event_id(config, body["sale_id"], body["line_no"], body["revision"]),
    )
    validate_record("sale_event", body)
    _sale_amounts(body)
    _sale_context(body)
    return body


def _sale_context(body):
    if body["schema_version"] != 2:
        return
    ctx = body["source_context"]
    pairs = [
        (ctx["product"]["product_id"], body["product_id"]),
        (ctx["product"]["sku"], body["sku"]),
        (ctx["selling_location"]["location_id"], body["selling_location_id"]),
        (ctx["fulfillment_location"]["location_id"], body["fulfillment_location_id"]),
        (ctx["customer"]["customer_id"] if ctx["customer"] else None, body["customer_id"]),
        (ctx["promotion"]["promotion_id"] if ctx["promotion"] else None, body["promotion_id"]),
        (
            ctx["promotion"]["rule_version"] if ctx["promotion"] else None,
            body["promotion_rule_version"],
        ),
        (ctx["captured_at"], body["sale_ts"]),
    ]
    if ctx["membership"]:
        pairs.append((ctx["membership"]["customer_id"], body["customer_id"]))
    if any(left != right for left, right in pairs):
        raise ContractError("Sale context references do not match the sales line")


def _sale_amounts(body):
    gross = Decimal(body["gross_amount"])
    discount = Decimal(body["discount_amount"])
    net = Decimal(body["net_amount_ex_tax"])
    if (
        gross != body["quantity"] * Decimal(body["unit_price"])
        or not 0 <= discount <= gross
        or net != gross - discount
        or Decimal(body["total_amount"]) != net + Decimal(body["tax_amount"])
    ):
        raise ContractError("Sale source monetary equations do not reconcile")
    if (body["promotion_id"] is None) != (body["promotion_rule_version"] is None):
        raise ContractError("Promotion ID and version must be supplied together")
    if body["promotion_id"] is None and discount:
        raise ContractError("Discount has no promotion reference")


def export_store_batch(source, config, business_date, output, test_run_id=None):
    if date.fromisoformat(business_date).isoformat() != business_date:
        raise ContractError("Business date must be YYYY-MM-DD")
    rows = [sale_event(row, config) for row in source.store_sale_lines(business_date)]
    baskets = defaultdict(list)
    controls = defaultdict(list)
    for row in rows:
        if row["channel"] != "STORE" or row["business_date"] != business_date:
            raise ContractError("Store batch contains a different channel or business date")
        baskets[row["sale_id"]].append(row)
        controls[row["selling_location_id"]].append(row)
    for lines in baskets.values():
        expected = lines[0]["sale_line_count"]
        identities = {line["line_no"] for line in lines}
        headers = {
            (
                line["sale_line_count"],
                line["selling_location_id"],
                line["customer_id"],
                line["sale_ts"],
                line["currency"],
            )
            for line in lines
        }
        if len(headers) != 1 or len(identities) != len(lines) or len(lines) != expected:
            raise ContractError("Incomplete, duplicate or inconsistent source basket")
    totals = [
        {
            "selling_location_id": location,
            "channel": "STORE",
            "business_date": business_date,
            "line_count": len(lines),
            "basket_count": len({r["sale_id"] for r in lines}),
            "sale_net_ex_tax": f"{sum((Decimal(r['net_amount_ex_tax']) for r in lines), Decimal(0)):.2f}",
        }
        for location, lines in sorted(controls.items())
    ]
    return publish(
        output,
        {"store_sale_lines": rows, "source_control_totals": totals},
        {
            "kind": "TEST_INTRADAY_SNAPSHOT" if test_run_id else "OFFLINE_SQL_SALES_EXPORT",
            **({"test_run_id": test_run_id, "business_day_closed": False} if test_run_id else {}),
            "source_epoch": config["source_epoch"],
            "business_date": business_date,
            "source_has_no_sales": not rows,
            "sql_inventory_mutated": False,
        },
    )


def _pending_online(source, config, limit):
    if not 1 <= limit <= 10000:
        raise ContractError("Online limit must be between 1 and 10000")
    rows = source.pending_online_events(limit)
    events = []
    for row in rows:
        body = json.loads(row["payload_json"])
        validate_record("sale_event", body)
        _sale_amounts(body)
        _sale_context(body)
        if (
            row["channel"] != "ONLINE"
            or body["channel"] != "ONLINE"
            or body["source_epoch"] != config["source_epoch"]
            or body["source_system"] != config["source_system"]
            or row["event_id"] != body["event_id"]
            or row["schema_version"] != body["schema_version"]
            or row["sale_id"] != body["sale_id"]
            or row["sale_line_no"] != body["line_no"]
            or body["event_id"]
            != event_id(config, body["sale_id"], body["line_no"], body["revision"])
        ):
            raise ContractError(
                "Outbox payload identity/channel/epoch does not match source contract"
            )
        events.append(body)
    return events


def preview_online(source, config, limit, output):
    events = _pending_online(source, config, limit)
    return publish(
        output,
        {"online_sale_events": events},
        {
            "kind": "ONLINE_OUTBOX_PREVIEW",
            "source_epoch": config["source_epoch"],
            "events_sent": 0,
            "outbox_mutated": False,
        },
    )


def publish_online(source, config, limit, sender, should_stop=None):
    events = _pending_online(source, config, limit)
    sent = 0
    for body in events:
        if should_stop and should_stop():
            break
        source.record_online_attempt(body["event_id"])
        # send() must return only after broker acknowledgment. A crash before the SQL
        # update can resend the SAME ID. This is at-least-once, not cross-system atomicity.
        sender.send(body, partition_key=body["sale_id"])
        source.mark_online_published(body["event_id"])
        sent += 1
    return {"events_acknowledged_and_marked": sent, "delivery_semantics": "AT_LEAST_ONCE"}


def parse_lsn(value):
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-fA-F]{20}", value):
        raise ContractError("LSN must be 0x followed by exactly 20 hexadecimal digits")
    return bytes.fromhex(value[2:])


def export_cdc(source, config, capture_instance, from_value, to_value, output, limit=10000):
    if capture_instance not in CAPTURE_INSTANCES:
        raise ContractError("Only the two reviewed inventory capture instances are allowed")
    if not 1 <= limit <= 100000:
        raise ContractError("CDC row limit must be between 1 and 100000")
    lower, upper = parse_lsn(from_value), parse_lsn(to_value)
    minimum, maximum = source.cdc_bounds(capture_instance)
    if not minimum or not maximum or minimum == bytes(10):
        raise ContractError("No usable CDC retention interval is available")
    if lower < minimum:
        raise ContractError(
            "CDC retention gap: controlled rebootstrap is required; do not skip ahead"
        )
    if lower > upper or upper > maximum:
        raise ContractError("Requested CDC interval is not inside captured source bounds")
    raw = source.cdc_changes(capture_instance, lower, upper, limit)
    if len(raw) > limit:
        raise ContractError(
            "CDC interval exceeds row limit; narrow the LSN interval, never truncate"
        )
    rows = []
    for record in raw:
        body = {key: wire_value(value) for key, value in record.items()}
        identity = [
            config["source_epoch"],
            capture_instance,
            *[body[key] for key in CAPTURE_INSTANCES[capture_instance]],
            body["__$start_lsn"],
            body["__$seqval"],
            body["__$operation"],
        ]
        rows.append(
            {
                "record_id": hashlib.sha256(json_line(identity).encode()).hexdigest(),
                "source_system": config["source_system"],
                "source_epoch": config["source_epoch"],
                "capture_instance": capture_instance,
                "record_kind": "CHANGE",
                "raw_payload": body,
            }
        )
    return publish_atomic(
        output,
        {"inventory_cdc_changes": rows},
        {
            "kind": "NATIVE_SQL_CDC_INTERVAL",
            "capture_instance": capture_instance,
            "source_epoch": config["source_epoch"],
            "from_lsn": from_value,
            "to_lsn": to_value,
            "sql_commit_time_raw_zone": "SERVER_LOCAL_UNCONVERTED",
            "cursor_advanced": False,
            "initial_snapshot_included": False,
        },
    )
