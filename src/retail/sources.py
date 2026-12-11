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
        source = SqlSource(connection, config)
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
    def __init__(self, connection, config=None):
        self.connection = connection
        self.config = config

    @property
    def files(self):
        from retail.file_source import FileStore

        return FileStore(self.config)

    def _rows(self, statement, *parameters):
        cursor = self.connection.cursor()
        try:
            cursor.execute(statement, *parameters)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def store_sale_lines(self, business_date):
        return self.files.store_sale_lines(business_date)

    def pending_online_events(self, limit):
        return self.files.pending_online_events(limit)

    def record_online_attempt(self, event_id):
        self.files.record_online_attempt(event_id)

    def mark_online_published(self, event_id):
        self.files.mark_online_published(event_id)

    def inventory_rows(self):
        rows = self._rows("SELECT * FROM dbo.inventory_balance ORDER BY location_id,product_id")
        self.connection.commit()
        return rows

    def inventory_balance(self, location, product):
        rows = self._rows(
            "SELECT * FROM dbo.inventory_balance WHERE location_id=? AND product_id=?",
            location,
            product,
        )
        self.connection.commit()
        return rows[0] if rows else None

    def setup_inventory_requests(self):
        self.connection.execute("""IF OBJECT_ID('deployment.inventory_requests','U') IS NULL
          CREATE TABLE deployment.inventory_requests(request_id varchar(80) PRIMARY KEY,
            request_hash char(64) NOT NULL, command_count int NOT NULL,
            committed_at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());""")
        self.connection.commit()

    def apply_inventory(self, request_id, request_hash, commands):
        if not commands:
            return
        if len(request_id) > 80 or len(request_hash) != 64:
            raise ContractError("Invalid inventory request identity")
        db = self.connection
        try:
            db.execute("IF @@TRANCOUNT=0 BEGIN TRANSACTION;")
            db.execute("""DECLARE @r int; EXEC @r=sys.sp_getapplock
              @Resource='RetailPS07-source-writer',@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=10000;
              IF @r<0 THROW 51000,'Inventory writer is busy.',1;""")
            registered = self._rows(
                "SELECT source_epoch FROM deployment.source_dataset WHERE slot=1"
            )
            if not registered or registered[0]["source_epoch"] != self.config["source_epoch"]:
                raise ContractError("Inventory command source epoch mismatch")
            prior = self._rows(
                "SELECT request_hash FROM deployment.inventory_requests WHERE request_id=?",
                request_id,
            )
            if prior:
                if prior[0]["request_hash"] != request_hash:
                    raise ContractError("Inventory request ID reused with different payload")
                db.commit()
                return
            for c in commands:
                if (
                    type(c["delta"]) is not int
                    or not c["delta"]
                    or c["movement_type"] not in {"SALE_ISSUE", "SELLABLE_RETURN", "RECEIPT"}
                ):
                    raise ContractError("Invalid stock command")
                row = self._rows(
                    "SELECT * FROM dbo.inventory_balance WITH(UPDLOCK,HOLDLOCK) WHERE location_id=? AND product_id=?",
                    c["location_id"],
                    c["product_id"],
                )
                if not row or row[0]["on_hand_qty"] + c["delta"] < row[0]["reserved_qty"]:
                    raise ContractError("Unknown inventory key or insufficient available stock")
                b = row[0]
                sequence = b["last_movement_seq"] + 1
                from retail.business_types import instant

                when = instant(c["effective_ts"])
                db.execute(
                    "UPDATE dbo.inventory_balance SET on_hand_qty=on_hand_qty+?,last_movement_seq=?,updated_at=? WHERE location_id=? AND product_id=?",
                    c["delta"],
                    sequence,
                    when,
                    c["location_id"],
                    c["product_id"],
                )
                movement = {
                    "movement_id": c["movement_id"],
                    "location_id": c["location_id"],
                    "product_id": c["product_id"],
                    "movement_seq": sequence,
                    "effective_ts": when,
                    "movement_type": c["movement_type"],
                    "signed_qty": c["delta"],
                    "unit_cost": b["unit_cost"],
                    "created_at": when,
                }
                for key in (
                    "sale_id",
                    "sale_line_no",
                    "return_id",
                    "return_line_no",
                    "receipt_id",
                    "receipt_line_no",
                ):
                    movement[key] = c.get(key)
                fields = ",".join("[" + k + "]" for k in movement)
                db.execute(
                    f"INSERT dbo.inventory_movement({fields}) VALUES({','.join('?' for _ in movement)})",
                    *movement.values(),
                )
            db.execute(
                "INSERT deployment.inventory_requests(request_id,request_hash,command_count) VALUES(?,?,?)",
                request_id,
                request_hash,
                len(commands),
            )
            db.commit()
        except Exception:
            db.rollback()
            raise

    def initialize_inventory(self, balances, start_at, digest):
        from retail.business_types import instant, stable_id

        db = self.connection
        try:
            db.execute("IF @@TRANCOUNT=0 BEGIN TRANSACTION;")
            registered = self._rows(
                "SELECT source_epoch,seed_digest FROM deployment.source_dataset WHERE slot=1"
            )
            if registered:
                if registered[0] != {
                    "source_epoch": self.config["source_epoch"],
                    "seed_digest": digest,
                }:
                    raise ContractError("Inventory already belongs to another seed or epoch")
                db.commit()
                return
            if self._rows("SELECT TOP(1) product_id FROM dbo.inventory_balance"):
                raise ContractError("Cannot reseed unregistered inventory")
            for row in balances:
                b = {**row, "updated_at": instant(row["updated_at"]), "last_movement_seq": 1}
                fields = ",".join("[" + k + "]" for k in b)
                db.execute(
                    f"INSERT dbo.inventory_balance({fields}) VALUES({','.join('?' for _ in b)})",
                    *b.values(),
                )
                db.execute(
                    "INSERT dbo.inventory_movement(movement_id,location_id,product_id,movement_seq,effective_ts,movement_type,signed_qty,unit_cost,created_at) VALUES(?,?,?,1,?,?,?,?,?)",
                    stable_id(
                        "MV-",
                        "OPENING",
                        self.config["source_epoch"],
                        row["location_id"],
                        row["product_id"],
                    ),
                    row["location_id"],
                    row["product_id"],
                    instant(start_at),
                    "OPENING",
                    row["on_hand_qty"],
                    row["unit_cost"],
                    instant(start_at),
                )
            db.execute(
                "INSERT deployment.source_dataset(slot,source_epoch,seed_digest) VALUES(1,?,?)",
                self.config["source_epoch"],
                digest,
            )
            db.commit()
        except Exception:
            db.rollback()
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
