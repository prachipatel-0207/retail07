"""Prepare checksum-verified ADLS master files before retiring redundant tables."""

import hashlib
import json
import re
from pathlib import Path

from retail.adls import upload_delivery
from retail.cdc_pipeline import save_state
from retail.local_workflow import dataset_scope
from retail.reference_files import local_reference_deliveries, split_reference_delivery
from retail.sources import load_source_config
from retail.trial_cloud import ROOT, download_delivery, protected_trial, read_json, storage


def prepare(account):
    protected_trial(account)
    config = load_source_config(ROOT / "conf/source.local.json")
    dataset_scope(ROOT / "data", config)
    output = ROOT / "data/reference"
    folders = list(local_reference_deliveries(ROOT / "data"))
    receipts = []
    with storage(account) as (_, fs):
        prefix = "retail/dev/batch/ready"
        if fs.get_directory_client(prefix).exists():
            for item in fs.get_paths(path=prefix, recursive=True):
                if item.is_directory or not re.fullmatch(
                    re.escape(prefix) + r"/[a-f0-9]{64}/manifest\.json", item.name
                ):
                    continue
                remote = item.name.rsplit("/", 1)[0]
                manifest_bytes = fs.get_file_client(item.name).download_file().readall()
                manifest = json.loads(manifest_bytes)
                from retail.bronze import REFERENCE_FILES

                if not any(Path(x["path"]).stem in REFERENCE_FILES for x in manifest["files"]):
                    continue
                cache = (
                    ROOT / "data/state/reference-migration/cloud-batch" / remote.rsplit("/", 1)[-1]
                )
                folders.append(download_delivery(fs, remote, cache))
        seen = set()
        for folder in folders:
            version = split_reference_delivery(folder, output, account["source_epoch"])
            if version is None or version.name in seen:
                continue
            seen.add(version.name)
            print("Publishing verified reference version " + version.name, flush=True)
            receipt = upload_delivery(version, fs, "retail/dev", "reference")
            # Read-back verification is required before any table can be dropped.
            assert upload_delivery(version, fs, "retail/dev", "reference")["already_published"]
            receipts.append(
                {
                    **receipt,
                    "manifest_sha256": hashlib.sha256(
                        (version / "manifest.json").read_bytes()
                    ).hexdigest(),
                }
            )
    report = {
        "source_epoch": account["source_epoch"],
        "reference_versions": receipts,
        "files_read_back_and_verified": True,
        "tables_dropped": False,
    }
    save_state(ROOT / "data/state/reference-migration/prepared.json", report)
    return report


if __name__ == "__main__":
    print(json.dumps(prepare(read_json(ROOT / "conf/azure.dev.json")), indent=2))
