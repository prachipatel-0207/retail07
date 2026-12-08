"""Reversible local retirement; verify existing Silver business outputs do not change."""

import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

from deltalake import DeltaTable

from retail.bronze import REFERENCE_TABLES
from retail.cdc_pipeline import save_state
from retail.local_state import writer_lock
from retail.local_workflow import dataset_scope
from retail.reference_files import (
    archive_legacy_tables,
    local_reference_deliveries,
    reference_records,
)
from retail.silver_store import build_silver, published_path
from retail.sources import load_source_config
from retail.validation import ContractError


def fingerprint(row):
    return row["_entity"], hashlib.sha256(row["raw_payload"].encode()).hexdigest()


def migrate(root, config, settings):
    dataset_scope(root, config)
    initial = published_path(root)
    before = json.loads((initial / "manifest.json").read_text()) if initial else None
    with writer_lock(root):
        with writer_lock(root, "silver.lock"):
            reference = defaultdict(Counter)
            seen = set()
            for folder in local_reference_deliveries(root):
                for table, rows in reference_records(
                    folder, config["source_epoch"], include_seed=True
                ).items():
                    for row in rows:
                        if row["_ingest_id"] not in seen:
                            seen.add(row["_ingest_id"])
                            reference[table][fingerprint(row)] += 1
            coverage = {}
            for name in sorted(REFERENCE_TABLES):
                path = root / "bronze" / name
                if not (path / "_delta_log").exists():
                    continue
                rows = (
                    DeltaTable(str(path))
                    .to_pyarrow_dataset()
                    .to_table(columns=["_entity", "raw_payload"])
                    .to_pylist()
                )
                missing = Counter(fingerprint(row) for row in rows) - reference[name]
                if missing:
                    raise ContractError(
                        f"Missing original file values for {name}; refusing archival"
                    )
                coverage[name] = len(rows)
            archived = archive_legacy_tables(root)
        if before:
            baseline = {
                k: v
                for k, v in before["table_business_hashes"].items()
                if k not in {"quarantine_records", "quarantine_corrections", "dq_metrics"}
            }

            def unchanged(destination):
                report = json.loads((destination / "manifest.json").read_text())
                actual = {k: report["table_business_hashes"][k] for k in baseline}
                if actual != baseline:
                    changed = [k for k in baseline if actual[k] != baseline[k]]
                    raise ContractError("Silver changed unexpectedly: " + ",".join(changed))

            current = build_silver(root, config, settings, before_publish=unchanged)
            silver = {
                "business_tables_unchanged": len(baseline),
                "generation": current["generation"],
            }
        else:
            silver = {"existing_silver_publication": False}
    result = {"file_coverage": coverage, **archived, **silver}
    save_state(root / "state/reference-migration.json", result)
    return result


if __name__ == "__main__":
    project = Path(__file__).resolve().parents[2]
    config = load_source_config(project / "conf/source.local.json")
    settings = json.loads((project / "conf/silver.local.json").read_text())
    results = {}
    for folder in (project / "data", project / "data/cloud-dev"):
        if (folder / "state/dataset.json").exists():
            results[str(folder)] = migrate(folder, config, settings)
    print(json.dumps(results, indent=2))
