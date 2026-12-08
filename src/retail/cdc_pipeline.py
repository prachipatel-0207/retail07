"""Quiesced native-CDC bootstrap and durable local spool checkpoints."""

import hashlib
import json
import time
import uuid
from pathlib import Path

from retail.delivery import json_line, publish_atomic, verify
from retail.source_delivery import export_cdc, parse_lsn
from retail.sources import CAPTURE_INSTANCES, wire_value
from retail.validation import ContractError


def save_state(path, body):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json_line(body), encoding="utf-8")
    temporary.replace(path)


def bootstrap(source, config, output, state_path, timeout=45):
    state_path = Path(state_path)
    if state_path.exists():
        current = json.loads(state_path.read_text())
        if current["source_epoch"] != config["source_epoch"]:
            raise ContractError("CDC state belongs to another source epoch")
        verify(current["bootstrap_delivery"])
        return {"already_bootstrapped": True, **current}
    db = source.connection
    # A private capture fence proves inventory commits before it have been scanned.
    db.execute("""IF OBJECT_ID('deployment.cdc_fence','U') IS NULL
      CREATE TABLE deployment.cdc_fence(fence_id varchar(40) PRIMARY KEY,created_at datetime2(3) NOT NULL);
      IF NOT EXISTS(SELECT 1 FROM sys.tables WHERE object_id=OBJECT_ID('deployment.cdc_fence') AND is_tracked_by_cdc=1)
       EXEC sys.sp_cdc_enable_table @source_schema=N'deployment',@source_name=N'cdc_fence',
        @capture_instance=N'deployment_cdc_fence',@role_name=N'retail_cdc_reader',@supports_net_changes=0;""")
    db.commit()
    db.execute("""DECLARE @r int; EXEC @r=sys.sp_getapplock @Resource='RetailPS07-source-writer',
      @LockMode='Exclusive',@LockOwner='Session',@LockTimeout=10000;
      IF @r<0 THROW 51000,'Cannot quiesce source writers.',1;""")
    db.commit()
    try:
        fence = uuid.uuid4().hex
        db.execute("INSERT deployment.cdc_fence VALUES(?,SYSUTCDATETIME());", fence)
        db.commit()
        deadline = time.monotonic() + timeout
        rows = []
        while time.monotonic() < deadline:
            rows = source._rows(
                "SELECT TOP(1) __$start_lsn AS lsn FROM cdc.deployment_cdc_fence_CT WHERE fence_id=?;",
                fence,
            )
            db.commit()
            if rows:
                break
            time.sleep(1)
        if not rows:
            raise ContractError(
                "Native CDC fence was not captured before timeout; check Agent/capture health"
            )
        boundary = wire_value(rows[0]["lsn"])
        records = []
        for capture, keys in CAPTURE_INSTANCES.items():
            table = capture.removeprefix("dbo_")
            for row in source._rows(f"SELECT * FROM dbo.[{table}];"):
                body = {key: wire_value(value) for key, value in row.items()}
                identity = [config["source_epoch"], capture, fence, *[body[key] for key in keys]]
                records.append(
                    {
                        "record_id": hashlib.sha256(json_line(identity).encode()).hexdigest(),
                        "source_system": config["source_system"],
                        "source_epoch": config["source_epoch"],
                        "capture_instance": capture,
                        "record_kind": "SNAPSHOT",
                        "snapshot_boundary_lsn": boundary,
                        "raw_payload": body,
                    }
                )
        publish_atomic(
            output,
            {"inventory_cdc_changes": records},
            {
                "kind": "QUIESCED_SQL_CDC_SNAPSHOT",
                "source_epoch": config["source_epoch"],
                "snapshot_boundary_lsn": boundary,
            },
        )
        verify(output)
        state = {
            "source_epoch": config["source_epoch"],
            "last_spooled_lsn": boundary,
            "bootstrap_delivery": str(Path(output).resolve()),
            "checkpoint_semantics": "DURABLE_LOCAL_SPOOL",
        }
        save_state(state_path, state)
        return state
    finally:
        db.rollback()
        db.execute(
            "EXEC sys.sp_releaseapplock @Resource='RetailPS07-source-writer',@LockOwner='Session';"
        )
        db.commit()


def poll(source, config, spool_root, state_path):
    state = json.loads(Path(state_path).read_text())
    if state["source_epoch"] != config["source_epoch"]:
        raise ContractError("Wrong source epoch for CDC cursor")
    last = parse_lsn(state["last_spooled_lsn"])
    upper = source._rows("SELECT sys.fn_cdc_get_max_lsn() AS lsn;")[0]["lsn"]
    source.connection.commit()
    if upper <= last:
        return {"new_interval": False}
    lower = source._rows("SELECT sys.fn_cdc_increment_lsn(?) AS lsn;", last)[0]["lsn"]
    source.connection.commit()
    deliveries = []
    for capture in CAPTURE_INSTANCES:
        output = Path(spool_root) / capture / f"{lower.hex()}-{upper.hex()}"
        if output.exists():
            manifest = verify(output)
            meta = manifest["metadata"]
            if (
                meta.get("from_lsn") != wire_value(lower)
                or meta.get("to_lsn") != wire_value(upper)
                or meta.get("source_epoch") != config["source_epoch"]
            ):
                raise ContractError("Existing CDC spool interval conflicts with source cursor")
        else:
            export_cdc(
                source, config, capture, wire_value(lower), wire_value(upper), output, limit=100000
            )
        deliveries.append(str(output.resolve()))
    state.update(last_spooled_lsn=wire_value(upper), last_deliveries=deliveries)
    save_state(state_path, state)
    return {"new_interval": True, "deliveries": deliveries, "upper_lsn": wire_value(upper)}


def recover_retention_gap(source, config, root):
    """Preserve the old spool and explicitly resnapshot after an expired cursor."""
    root = Path(root)
    cursor = root / "state/cdc.json"
    if not cursor.exists():
        return {"recovered": False, "reason": "initial bootstrap will run"}
    previous = json.loads(cursor.read_text())
    if previous["source_epoch"] != config["source_epoch"]:
        raise ContractError("Wrong epoch for CDC recovery")
    last = parse_lsn(previous["last_spooled_lsn"])
    bounds = {capture: source.cdc_bounds(capture) for capture in CAPTURE_INSTANCES}
    if not any(last < minimum for minimum, maximum in bounds.values()):
        return {"recovered": False, "reason": "cursor is retained"}
    recovery_id = uuid.uuid4().hex
    audit_root = root / "state/cdc-recovery" / recovery_id
    save_state(audit_root / "previous-cursor.json", previous)
    fresh = bootstrap(
        source,
        config,
        root / "landing/cdc/recovery" / recovery_id,
        audit_root / "replacement-cursor.json",
    )
    audit = {
        "recovered": True,
        "source_epoch": config["source_epoch"],
        "previous_lsn": previous["last_spooled_lsn"],
        "retained_bounds": {k: [wire_value(x) for x in v] for k, v in bounds.items()},
        "new_boundary_lsn": fresh["last_spooled_lsn"],
        "snapshot": fresh["bootstrap_delivery"],
        "expired_before_after_images_reconstructed": False,
        "old_spool_preserved": True,
    }
    save_state(audit_root / "audit.json", audit)
    save_state(cursor, {**fresh, "recovery_audit": str((audit_root / "audit.json").resolve())})
    return audit
