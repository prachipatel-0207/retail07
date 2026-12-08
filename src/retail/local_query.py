"""Read-only SQL previews over the actual published local Delta tables."""

import json
import re
import sqlite3
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from retail.validation import ContractError


def datasets(root):
    from deltalake import DeltaTable

    from retail.silver_store import published_path

    root = Path(root)
    result = {}
    for path in sorted((root / "bronze").glob("*")):
        if (path / "_delta_log").is_dir():
            result[("bronze", path.name)] = DeltaTable(str(path)).to_pyarrow_dataset()
    publication = published_path(root)
    if publication:
        for path in sorted(publication.glob("*")):
            if (path / "_delta_log").is_dir():
                dataset = DeltaTable(str(path)).to_pyarrow_dataset()
                result[("silver", path.name)] = dataset
                if path.name == "quarantine_records":
                    result[("quarantine", "records")] = dataset
                elif path.name == "quarantine_corrections":
                    result[("quarantine", "corrections")] = dataset
    return result


def tables(root):
    result = [
        {"table": f"{schema}.{name}", "rows": dataset.count_rows()}
        for (schema, name), dataset in datasets(root).items()
        if (schema, name)
        not in {("silver", "quarantine_records"), ("silver", "quarantine_corrections")}
    ]
    if not result:
        raise ContractError("No local tables yet: ingest source deliveries first")
    print(json.dumps(result, indent=2))
    return result


def query(root, sql):
    import pyarrow as pa

    sources = datasets(root)
    if not sources:
        raise ContractError("No local tables yet: ingest source deliveries first")
    requested = {}
    with closing(sqlite3.connect(":memory:")) as db:
        for schema in {schema for schema, table in sources}:
            db.execute(f"ATTACH DATABASE ':memory:' AS {schema}")
        for (schema, name), dataset in sources.items():
            if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
                raise ContractError("Invalid local table identifier")
            columns = ",".join('"' + f.name + '"' for f in dataset.schema)
            db.execute(f'CREATE TABLE {schema}."{name}" ({columns})')
        if re.search(r"\bgold\.", sql):
            from retail.gold import install_sqlite, rewrite_local
            from retail.silver_store import published_path

            publication = published_path(root)
            if not publication:
                raise ContractError("Gold requires a published local Silver generation")
            pointer = json.loads((Path(root) / "state/silver-current.json").read_text())
            report = json.loads((publication / "manifest.json").read_text())
            db.execute("ATTACH DATABASE ':memory:' AS silver_control")
            db.execute(
                "CREATE TABLE silver_control.current(slot,source_epoch,publication_id,published_at)"
            )
            db.execute(
                "INSERT INTO silver_control.current VALUES(?,?,?,?)",
                (
                    "current",
                    pointer["source_epoch"],
                    pointer["generation"],
                    report.get("created_at"),
                ),
            )
            install_sqlite(db)
            sql = rewrite_local(sql)
        allowed = {
            sqlite3.SQLITE_SELECT,
            sqlite3.SQLITE_READ,
            sqlite3.SQLITE_FUNCTION,
            sqlite3.SQLITE_RECURSIVE,
        }

        def authorize(action, table, column, schema, trigger):
            if action == sqlite3.SQLITE_READ and (schema, table) in sources:
                selected = requested.setdefault((schema, table), set())
                if column:
                    selected.add(column)
            return sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY

        db.set_authorizer(authorize)
        db.execute("EXPLAIN " + sql).fetchall()
        db.set_authorizer(None)
        for (schema, name), selected in requested.items():
            dataset = sources[(schema, name)]
            if not selected:
                db.executemany(
                    f'INSERT INTO {schema}."{name}" DEFAULT VALUES',
                    (() for _ in range(dataset.count_rows())),
                )
                continue
            fields = sorted(selected)
            columns = ",".join('"' + c + '"' for c in fields)
            for batch in dataset.to_batches(columns=fields):
                # Avoid Windows timezone-database lookup and keep decimal strings
                # exact in the preview. Stored Delta fields remain DECIMAL/TIMESTAMP.
                for index, field in enumerate(batch.schema):
                    if pa.types.is_timestamp(field.type):
                        batch = batch.set_column(
                            index,
                            field.name,
                            batch.column(index).cast(pa.timestamp("us")).cast(pa.string()),
                        )
                values = [
                    tuple(
                        str(r[c])
                        if isinstance(r[c], Decimal)
                        else r[c].isoformat()
                        if hasattr(r[c], "isoformat")
                        else r[c]
                        for c in fields
                    )
                    for r in batch.to_pylist()
                ]
                db.executemany(
                    f'INSERT INTO {schema}."{name}" ({columns}) VALUES ({",".join("?" for _ in fields)})',
                    values,
                )
        db.commit()
        db.set_authorizer(authorize)
        cursor = db.execute(sql)
        names = [c[0] for c in cursor.description]
        result = [dict(zip(names, row, strict=True)) for row in cursor.fetchmany(200)]
        more = cursor.fetchone() is not None
    print("Read-only local SQL preview (SQLite over Delta; maximum 200 result rows):")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if more:
        print("Additional rows omitted; add a LIMIT or aggregate.")
    return result
