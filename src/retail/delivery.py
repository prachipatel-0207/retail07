"""Immutable local delivery publication with a manifest committed last."""

import hashlib
import json
import uuid
from pathlib import Path

from retail.validation import ContractError


def json_line(record):
    return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"


def publish(path, entities, metadata):
    destination = Path(path)
    # A collision is never an instruction to delete or overwrite existing data.
    destination.mkdir(parents=True, exist_ok=False)
    manifest = {"manifest_version": 1, "metadata": metadata, "files": []}
    for entity in sorted(entities):
        content = "".join(json_line(row) for row in entities[entity]).encode("utf-8")
        name = f"{entity}.ndjson"
        pending = destination / f"{name}.tmp"
        pending.write_bytes(content)
        pending.rename(destination / name)
        manifest["files"].append(
            {
                "path": name,
                "row_count": len(entities[entity]),
                "byte_count": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
        )
    pending = destination / "manifest.json.tmp"
    pending.write_text(json_line(manifest), encoding="utf-8", newline="\n")
    pending.rename(destination / "manifest.json")
    return manifest


def publish_atomic(path, entities, metadata):
    """Publish a complete immutable delivery through one directory rename."""
    destination = Path(path)
    if destination.exists():
        raise FileExistsError(f"Delivery already exists: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / (".pending-" + uuid.uuid4().hex)
    manifest = publish(temporary, entities, metadata)
    verify(temporary)
    temporary.rename(destination)
    return manifest


def verify(path, parse_json=True):
    root = Path(path).resolve()
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    seen = set()
    for item in manifest["files"]:
        name = item["path"]
        if Path(name).name != name or name in seen:
            raise ContractError("Manifest paths must be distinct local filenames")
        seen.add(name)
        target = (root / name).resolve()
        if target.parent != root:
            raise ContractError("Manifest path escapes delivery")
        content = target.read_bytes()
        rows = [line for line in content.decode("utf-8").splitlines() if line.strip()]
        if parse_json:
            for line in rows:
                json.loads(line)
        if (
            len(content) != item["byte_count"]
            or len(rows) != item["row_count"]
            or hashlib.sha256(content).hexdigest() != item["sha256"]
        ):
            raise ContractError(f"Delivery integrity mismatch: {name}")
    actual = {p.name for p in root.iterdir() if p.is_file() and p.name != "manifest.json"}
    if actual != seen:
        raise ContractError("Delivery contains missing, temporary or unmanifested files")
    return manifest
