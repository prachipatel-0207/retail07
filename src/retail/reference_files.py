"""Immutable raw reference files feeding Silver, without reference Bronze tables."""

import hashlib
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

from retail.bronze import REFERENCE_FILES, REFERENCE_TABLES, raw_envelope
from retail.cdc_pipeline import save_state
from retail.delivery import json_line, verify
from retail.validation import ContractError


def split_reference_delivery(folder, output, epoch, observed_at=None):
    folder, output = Path(folder), Path(output)
    manifest = verify(folder, parse_json=False)
    files = [x for x in manifest["files"] if Path(x["path"]).stem in REFERENCE_FILES]
    if not files:
        return None
    metadata = manifest.get("metadata", {})
    declared = metadata.get("source_epoch", metadata.get("config", {}).get("source_epoch"))
    if declared is not None and declared != epoch:
        raise ContractError("Reference delivery belongs to another source epoch")
    if metadata.get("kind") == "VERSIONED_REFERENCE_FILES":
        return folder
    origin = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
    observed_at = (
        observed_at
        or datetime.fromtimestamp(
            (folder / "manifest.json").stat().st_mtime, timezone.utc
        ).isoformat()
    )
    derived = {
        "manifest_version": 1,
        "files": files,
        "metadata": {
            "kind": "VERSIONED_REFERENCE_FILES",
            "source_epoch": epoch,
            "source_manifest_sha256": origin,
            "source_metadata": metadata,
            "observed_at": observed_at,
        },
    }
    content = json_line(derived).encode()
    target = output / "ready" / hashlib.sha256(content).hexdigest()
    if target.exists():
        verify(target, parse_json=False)
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = target.parent / (".pending-" + uuid.uuid4().hex)
    stage.mkdir()
    for item in files:
        shutil.copyfile(folder / item["path"], stage / item["path"])
    (stage / "manifest.json").write_bytes(content)
    verify(stage, parse_json=False)
    stage.rename(target)
    return target


def reference_records(folder, epoch, observations=None, include_seed=False):
    folder = Path(folder)
    manifest = verify(folder, parse_json=False)
    metadata = manifest.get("metadata", {})
    declared = metadata.get("source_epoch", metadata.get("config", {}).get("source_epoch"))
    if declared is not None and declared != epoch:
        raise ContractError("Reference file belongs to another source epoch")
    manifest_digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
    origin = metadata.get("source_manifest_sha256") or manifest_digest
    observed = (
        metadata.get("observed_at")
        or datetime.fromtimestamp(
            (folder / "manifest.json").stat().st_mtime, timezone.utc
        ).isoformat()
    )
    result = {}
    for item in manifest["files"]:
        entity = Path(item["path"]).stem
        if entity not in REFERENCE_FILES or (entity == "inventory_balances" and not include_seed):
            continue  # Opening stock evidence is retained as a file; CDC initializes stock.
        for number, raw in enumerate(
            (folder / item["path"]).read_text(encoding="utf-8").split("\n"), 1
        ):
            if not raw.strip():
                continue
            row = raw_envelope(
                raw,
                "batch",
                "RETAIL_SQL",
                epoch,
                origin,
                f"{origin}:{item['path']}:{item['sha256']}:{number}",
                _entity=entity,
                _file_path=str(folder / item["path"]),
                _file_sha256=item["sha256"],
                _line_number=number,
            )
            row["_ingested_at"] = (observations or {}).get(row["_ingest_id"], observed)
            row["_reference_manifest"] = manifest_digest
            result.setdefault(REFERENCE_FILES[entity], []).append(row)
    return result


def transaction_delivery(folder, output, epoch):
    """Separate mixed exports; master bytes never enter new batch deliveries."""
    folder, output = Path(folder), Path(output)
    manifest = verify(folder, parse_json=False)
    files = [x for x in manifest["files"] if Path(x["path"]).stem not in REFERENCE_FILES]
    if not files:
        return None
    if len(files) == len(manifest["files"]):
        return folder
    derived = {
        "manifest_version": 1,
        "files": files,
        "metadata": {
            **manifest.get("metadata", {}),
            "source_epoch": epoch,
            "source_manifest_sha256": hashlib.sha256(
                (folder / "manifest.json").read_bytes()
            ).hexdigest(),
            "kind": "TRANSACTION_FILES_WITHOUT_MASTERS",
        },
    }
    content = json_line(derived).encode()
    target = output / "ready" / hashlib.sha256(content).hexdigest()
    if target.exists():
        verify(target, parse_json=False)
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    stage = target.parent / (".pending-" + uuid.uuid4().hex)
    stage.mkdir()
    for item in files:
        shutil.copyfile(folder / item["path"], stage / item["path"])
    (stage / "manifest.json").write_bytes(content)
    verify(stage, parse_json=False)
    stage.rename(target)
    return target


def local_reference_deliveries(root):
    root = Path(root)
    candidates = [root / "reference/source-seed/manifest.json"]
    candidates += sorted((root / "reference/ready").glob("*/manifest.json"))
    candidates += sorted((root / "landing/batch").rglob("manifest.json"))
    for file in candidates:
        if file.exists() and not any(part.startswith(".pending-") for part in file.parts):
            manifest = json.loads(file.read_text(encoding="utf-8"))
            if any(Path(x["path"]).stem in REFERENCE_FILES for x in manifest["files"]):
                yield file.parent


def read_reference_files(root, epoch):
    root = Path(root)
    path = root / "state/reference-observations.json"
    observations = json.loads(path.read_text()) if path.exists() else {}
    result, versions, seen = {}, {}, {}
    for folder in local_reference_deliveries(root):
        verify(folder, parse_json=False)
        digest = hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()
        versions[str(folder)] = digest
        for table, rows in reference_records(folder, epoch, observations).items():
            for row in rows:
                key = row["_ingest_id"]
                value = (row["_entity"], row["raw_payload"])
                if key in seen:
                    if seen[key] != value:
                        raise ContractError("Conflicting immutable reference identity")
                    continue
                seen[key] = value
                result.setdefault(table, []).append(row)
    return result, versions


def archive_legacy_tables(root):
    """Preserve ingest observation times and reversibly archive only the eight known tables."""
    import pyarrow as pa
    from deltalake import DeltaTable

    root = Path(root).resolve()
    observations_file = root / "state/reference-observations.json"
    observations = json.loads(observations_file.read_text()) if observations_file.exists() else {}
    archive = root / "archive/reference-bronze" / uuid.uuid4().hex
    moved = []
    for name in sorted(REFERENCE_TABLES):
        source = (root / "bronze" / name).resolve()
        if source.parent != (root / "bronze").resolve() or not source.is_relative_to(root):
            raise ContractError("Reference archive source escapes the dataset")
        if not (source / "_delta_log").exists():
            continue
        data = (
            DeltaTable(str(source))
            .to_pyarrow_dataset()
            .to_table(columns=["_ingest_id", "_ingested_at"])
        )
        stamps = data.column("_ingested_at").cast(pa.timestamp("us")).cast(pa.string()).to_pylist()
        for key, stamp in zip(data.column("_ingest_id").to_pylist(), stamps):
            observations[key] = stamp + "Z"
        save_state(observations_file, observations)
        destination = (archive / name).resolve()
        if not destination.is_relative_to(root) or destination.exists():
            raise ContractError("Unsafe reference archive destination")
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.rename(destination)
        moved.append(name)
    return {
        "archived_tables": moved,
        "archive": str(archive),
        "observations_preserved": len(observations),
    }
