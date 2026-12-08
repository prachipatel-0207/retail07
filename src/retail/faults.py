"""Corrupt delivery COPIES after source commits; never modify source stock."""

import hashlib
import json
import math
import random
from pathlib import Path

from retail.delivery import json_line, verify
from retail.validation import ContractError


def inject(folder, output, rate=0.02, seed=7):
    if not 0.01 <= rate <= 0.03:
        raise ContractError("Fault rate must be between 1% and 3%")
    folder = Path(folder)
    output = Path(output)
    original = verify(folder)
    rng = random.Random(seed)
    files = {}
    defects = []
    for item in original["files"]:
        lines = (folder / item["path"]).read_text(encoding="utf-8").splitlines()
        if item["path"] in {"store_sale_lines.ndjson", "online_sale_events.ndjson"} and lines:
            positions = rng.sample(range(len(lines)), max(1, math.ceil(len(lines) * rate)))
            for number, pos in enumerate(sorted(positions)):
                row = json.loads(lines[pos])
                reason = ["MISSING_PRODUCT", "NEGATIVE_QUANTITY", "MALFORMED_JSON"][number % 3]
                if reason == "MALFORMED_JSON":
                    lines[pos] = '{"malformed"'
                else:
                    row["product_id" if reason == "MISSING_PRODUCT" else "quantity"] = (
                        None if reason == "MISSING_PRODUCT" else -1
                    )
                    lines[pos] = json_line(row).rstrip("\n")
                defects.append({"file": item["path"], "line_number": pos + 1, "failure": reason})
        files[item["path"]] = "".join(line + "\n" for line in lines).encode()
    if not defects:
        raise ContractError("No sale-line records available to corrupt")
    output.mkdir(parents=True, exist_ok=False)
    entries = []
    for name, data in files.items():
        (output / name).write_bytes(data)
        entries.append(
            {
                "path": name,
                "row_count": len(data.decode().splitlines()),
                "byte_count": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    manifest = {
        "manifest_version": 1,
        "metadata": {
            "kind": "CONTROLLED_DELIVERY_CORRUPTION",
            "seed": seed,
            "faults": defects,
            "source_inventory_mutated": False,
        },
        "files": entries,
    }
    (output / "manifest.json").write_text(json_line(manifest), encoding="utf-8")
    verify(output, parse_json=False)
    return manifest
