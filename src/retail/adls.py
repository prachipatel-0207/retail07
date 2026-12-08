"""Immutable ADLS publication: stage a verified delivery, then atomically rename."""

import hashlib
from pathlib import Path

from retail.delivery import verify
from retail.validation import ContractError


def upload_delivery(folder, filesystem_client, prefix, source_type):
    if source_type not in {"api", "batch", "cdc", "stream", "reference"}:
        raise ContractError("Unknown ADLS delivery category")
    if any(x in {"", ".", ".."} for x in prefix.split("/")):
        raise ContractError("ADLS prefix must be a clean relative path")
    folder = Path(folder)
    manifest = verify(folder, parse_json=False)
    manifest_bytes = (folder / "manifest.json").read_bytes()
    identity = hashlib.sha256(manifest_bytes).hexdigest()
    final = f"{prefix}/{source_type}/ready/{identity}"
    stage = f"{prefix}/{source_type}/staging/{identity}"
    target = filesystem_client.get_directory_client(final)
    if target.exists():
        existing = target.get_file_client("manifest.json").download_file().readall()
        if existing != manifest_bytes:
            raise ContractError("Existing ADLS publication conflicts with this manifest")
        for item in manifest["files"]:
            data = target.get_file_client(item["path"]).download_file().readall()
            if hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ContractError("Published ADLS file checksum differs from manifest")
        return {"path": final, "already_published": True}

    def ensure(path):
        for number in range(1, len(path.split("/")) + 1):
            client = filesystem_client.get_directory_client("/".join(path.split("/")[:number]))
            if not client.exists():
                client.create_directory()

    ensure(stage)
    directory = filesystem_client.get_directory_client(stage)
    for item in manifest["files"]:
        # Stage is not consumed by Auto Loader; retrying incomplete staging is safe.
        client = directory.get_file_client(item["path"])
        content = (folder / item["path"]).read_bytes()
        if not content:
            # DataLakeFileClient.upload_data(b'') returns without creating a path.
            client.create_file()
        else:
            client.upload_data(
                content,
                overwrite=True,
                validate_content=True,
                chunk_size=1024 * 1024,
                max_concurrency=2,
            )
    directory.get_file_client("manifest.json").upload_data(manifest_bytes, overwrite=True)
    ensure(f"{prefix}/{source_type}/ready")
    directory.rename_directory(f"{filesystem_client.file_system_name}/{final}")
    return {"path": final, "already_published": False}
