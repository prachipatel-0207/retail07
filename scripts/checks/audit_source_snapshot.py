"""Read-only content hashes of a project's operational and control tables."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from retail.sources import connect_source, load_source_config, wire_value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    config = load_source_config(args.config)
    report = {"database": config["database"], "source_epoch": config["source_epoch"], "tables": {}}
    with connect_source(config) as source:
        for table in source._rows("""SELECT SCHEMA_NAME(schema_id) schema_name,name
            FROM sys.tables WHERE is_ms_shipped=0 AND SCHEMA_NAME(schema_id) IN ('dbo','deployment')
            ORDER BY schema_name,name;"""):
            schema, name = table["schema_name"], table["name"]
            if not all(re.fullmatch(r"[a-z][a-z0-9_]*", value) for value in [schema, name]):
                raise ValueError("Unexpected table identifier")
            keys = source._rows(
                """SELECT c.name FROM sys.indexes i
                JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
                JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
                WHERE i.object_id=OBJECT_ID(?) AND i.is_primary_key=1 ORDER BY ic.key_ordinal;""",
                schema + "." + name,
            )
            if not keys:
                raise ValueError("Audit requires a stable primary-key order")
            order = ",".join("[" + key["name"].replace("]", "]]") + "]" for key in keys)
            data = source._rows(f"SELECT * FROM [{schema}].[{name}] ORDER BY {order};")
            digest = hashlib.sha256()
            for row in data:
                digest.update(
                    (
                        json.dumps(wire_value(row), sort_keys=True, ensure_ascii=False) + "\n"
                    ).encode()
                )
            report["tables"][schema + "." + name] = {
                "rows": len(data),
                "sha256": digest.hexdigest(),
            }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {"database": config["database"], "tables_hashed": len(report["tables"])}, indent=2
        )
    )


if __name__ == "__main__":
    main()
