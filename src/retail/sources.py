"""Source SQL access. Reads do not create purchases or change stock."""

import json
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from retail.validation import ContractError

CAPTURE_INSTANCES = {
    "dbo_inventory_balance": ("location_id", "product_id"),
    "dbo_inventory_movement": ("movement_id",),
}


def load_source_config(path):
    config = json.loads(Path(path).read_text(encoding="utf-8"))
    required = {
        "server",
        "database",
        "odbc_driver",
        "source_system",
        "source_epoch",
        "eventhub_name",
    }
    if set(config) != required:
        raise ContractError("Source config must contain exactly the six documented settings")
    if any(not isinstance(value, str) or not value.strip() for value in config.values()):
        raise ContractError("Source configuration values must be nonempty strings")
    if config["database"] not in {
        "RetailPS07",
        "RetailPS07Simple",
        "RetailPS07QA",
        "RetailPS07Prod",
    }:
        raise ContractError("Source database is not an approved project database")
    return config


def wire_value(value):
    if isinstance(value, dict):
        return {key: wire_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [wire_value(item) for item in value]
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        # Application datetime2 source columns are defined as UTC.
        # Native LSN-to-time metadata is selected as a raw string, not mislabeled UTC.
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return (
            value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        )
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return "0x" + value.hex()
    return value


def _odbc_value(value):
    return "{" + value.replace("}", "}}") + "}"


@contextmanager
def connect_source(config):
    try:
        import pyodbc
    except ImportError as error:
        raise RuntimeError("Install requirements-sources.txt for SQL connectivity") from error
    connection = pyodbc.connect(
        f"DRIVER={_odbc_value(config['odbc_driver'])};"
        f"SERVER={_odbc_value(config['server'])};DATABASE={_odbc_value(config['database'])};"
        "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;",
        timeout=8,
        autocommit=False,
    )
    try:
        # Filtered-index tables require these options on sessions doing outbox updates.
        connection.execute(
            "SET ANSI_NULLS ON; SET QUOTED_IDENTIFIER ON; SET ANSI_PADDING ON; "
            "SET ANSI_WARNINGS ON; SET ARITHABORT ON; SET CONCAT_NULL_YIELDS_NULL ON; "
            "SET NUMERIC_ROUNDABORT OFF; SET XACT_ABORT ON;"
        )
        source = SqlSource(connection)
        registered = source._rows("SELECT OBJECT_ID('deployment.source_dataset','U') AS object_id;")
        if registered[0]["object_id"] is not None:
            epochs = source._rows(
                "SELECT source_epoch FROM deployment.source_dataset WHERE slot=1;"
            )
            if epochs and epochs[0]["source_epoch"] != config["source_epoch"]:
                raise ContractError("Source connection epoch differs from the registered dataset")
        connection.commit()
        yield source
    finally:
        connection.rollback()
        connection.close()


class SqlSource:
    def __init__(self, connection):
        self.connection = connection

    def _rows(self, statement, *parameters):
        cursor = self.connection.cursor()
        try:
            cursor.execute(statement, *parameters)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def store_sale_lines(self, business_date):
        # A serializable read keeps header/line consistency while this bounded export runs.
        self.connection.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
        try:
            incomplete = self._rows(
                """SELECT TOP (1) h.sale_id FROM dbo.sale_header h
                LEFT JOIN dbo.sale_line l ON l.sale_id=h.sale_id
                WHERE h.channel='STORE' AND h.status='COMPLETED' AND h.business_date=?
                GROUP BY h.sale_id,h.line_count HAVING COUNT(l.line_no)<>h.line_count;""",
                business_date,
            )
            if incomplete:
                raise ContractError("Source contains an incomplete completed store basket")
            rows = self._rows(
                """SELECT h.sale_id,l.line_no,h.line_count AS sale_line_count,h.channel,
                h.selling_location_id,l.fulfillment_location_id,h.customer_id,
                l.product_id,p.sku,l.quantity,l.unit_price,l.promotion_id,
                l.promotion_rule_version,l.gross_amount,l.discount_amount,l.net_amount_ex_tax,
                l.tax_amount,l.total_amount,l.points_earned,h.currency,h.sale_ts,
                h.business_date,h.status,l.revision
                FROM dbo.sale_header h JOIN dbo.sale_line l ON l.sale_id=h.sale_id
                JOIN dbo.product p ON p.product_id=l.product_id
                WHERE h.channel='STORE' AND h.status='COMPLETED' AND h.business_date=?
                ORDER BY h.sale_id,l.line_no;""",
                business_date,
            )
            # New purchases freeze descriptive source attributes in the same SQL
            # transaction as stock and sales. Legacy sales remain explicit v1.
            if (
                self._rows("SELECT OBJECT_ID('deployment.sale_line_snapshot','U') AS object_id;")[
                    0
                ]["object_id"]
                is not None
            ):
                snapshots = self._rows(
                    """SELECT s.sale_id,s.line_no,s.payload_json
                    FROM deployment.sale_line_snapshot s
                    JOIN dbo.sale_header h ON h.sale_id=s.sale_id
                    WHERE h.channel='STORE' AND h.business_date=?;""",
                    business_date,
                )
                frozen = {
                    (s["sale_id"], s["line_no"]): json.loads(s["payload_json"]) for s in snapshots
                }
                for index, row in enumerate(rows):
                    body = frozen.get((row["sale_id"], row["line_no"]))
                    if body is not None:
                        # SKU is also frozen: a master edit must not rewrite history.
                        if any(
                            body[key] != wire_value(value)
                            for key, value in row.items()
                            if key != "sku"
                        ):
                            raise ContractError("Sale differs from its immutable source snapshot")
                        rows[index] = body
            self.connection.commit()
            return rows
        finally:
            self.connection.rollback()
            self.connection.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED;")
            self.connection.commit()

    def pending_online_events(self, limit):
        rows = self._rows(
            """SELECT TOP (?) o.event_id,o.sale_id,o.sale_line_no,o.payload_json,o.schema_version,h.channel
            FROM dbo.event_outbox o
            JOIN dbo.sale_header h ON h.sale_id=o.sale_id
            WHERE o.published_at IS NULL AND o.event_type='ONLINE_SALE_LINE'
            ORDER BY o.occurred_at,o.event_id;""",
            limit,
        )
        self.connection.commit()  # Release read locks before any network send.
        return rows

    def record_online_attempt(self, event_id):
        try:
            self.connection.execute(
                "UPDATE dbo.event_outbox SET publish_attempts=publish_attempts+1 "
                "WHERE event_id=? AND published_at IS NULL;",
                event_id,
            )
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            raise

    def mark_online_published(self, event_id):
        try:
            self.connection.execute(
                "UPDATE dbo.event_outbox SET published_at=SYSUTCDATETIME() "
                "WHERE event_id=? AND published_at IS NULL;",
                event_id,
            )
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            raise

    def cdc_bounds(self, capture_instance):
        if capture_instance not in CAPTURE_INSTANCES:
            raise ContractError("Unsupported capture instance")
        tracked = self._rows(
            "SELECT is_tracked_by_cdc FROM sys.tables WHERE object_id=OBJECT_ID(?);",
            "dbo." + capture_instance.removeprefix("dbo_"),
        )
        if not tracked or not tracked[0]["is_tracked_by_cdc"]:
            raise ContractError("Table-level CDC is not enabled; resolve SQL setup first")
        rows = self._rows(
            "SELECT sys.fn_cdc_get_min_lsn(?) AS min_lsn,sys.fn_cdc_get_max_lsn() AS max_lsn;",
            capture_instance,
        )
        self.connection.commit()
        return rows[0]["min_lsn"], rows[0]["max_lsn"]

    def cdc_changes(self, capture_instance, from_lsn, to_lsn, limit):
        if capture_instance not in CAPTURE_INSTANCES:
            raise ContractError("Unsupported capture instance")
        # Identifier is a fixed whitelist value; LSNs/count are bound parameters.
        rows = self._rows(
            f"""SELECT TOP (?) *, CONVERT(varchar(33),
            sys.fn_cdc_map_lsn_to_time(__$start_lsn),126) AS source_commit_time_raw
            FROM cdc.fn_cdc_get_all_changes_{capture_instance}(?,?,'all update old')
            ORDER BY __$start_lsn,__$seqval,__$operation;""",
            limit + 1,
            from_lsn,
            to_lsn,
        )
        self.connection.commit()
        return rows
