"""Read-only import of the old project's captured v3 response envelope."""

import hashlib
import json
import re
from pathlib import Path

from retail.delivery import publish
from retail.validation import validate_record


def import_cache(source, destination):
    source = Path(source)
    content = source.read_bytes()
    accepted, rejected, raw, seen = [], [], [], set()
    for line_number, line in enumerate(content.decode("utf-8-sig").splitlines(), 1):
        if not line.strip():
            continue
        identity = f"legacy-v3:{line_number}"
        raw.append({"record_id": identity, "raw_payload": line})
        try:
            envelope = json.loads(line)
            response = envelope.get("final_response")
            validation = envelope.get("validation") or {}
            if not isinstance(response, dict) or validation.get("http_status") != 200:
                raise ValueError("NO_SUCCESSFUL_HTTP_RESPONSE")
            if response.get("status") != "success":
                raise ValueError("PRODUCT_RESPONSE_NOT_SUCCESSFUL")
            product = response.get("product")
            if not isinstance(product, dict):
                raise ValueError("PRODUCT_OBJECT_MISSING")
            barcode = envelope.get("barcode") or product.get("code")
            if not isinstance(barcode, str) or not re.fullmatch(r"(?:\d{8}|\d{12,14})", barcode):
                raise ValueError("INVALID_BARCODE_SHAPE")
            product_name = product.get("product_name")
            if not isinstance(product_name, str) or not product_name.strip():
                raise ValueError("PRODUCT_NAME_MISSING")
            if barcode in seen:
                raise ValueError("DUPLICATE_BARCODE")
            brand = product.get("brands")
            brand = brand.strip() if isinstance(brand, str) and brand.strip() else None
            categories = product.get("categories_tags")
            category = (
                categories[0] if isinstance(categories, list) and categories else "UNCLASSIFIED"
            )
            row = {
                "barcode": barcode,
                "product_name": product_name.strip(),
                "brand": brand,
                "category": category,
                "source_record_id": identity,
            }
            validate_record("catalog", row)
            accepted.append(row)
            seen.add(barcode)
        except (ValueError, AttributeError, TypeError) as error:
            rejected.append(
                {"record_id": identity, "failure_reason": str(error), "raw_payload": line}
            )
    accepted.sort(key=lambda row: row["barcode"])
    return publish(
        destination,
        {"catalog": accepted, "rejected": rejected, "raw": raw},
        {
            "kind": "LEGACY_API_CACHE_IMPORT",
            "source_file": str(source.resolve()),
            "source_sha256": hashlib.sha256(content).hexdigest(),
            "live_api_calls": 0,
            "source_rows": len(raw),
            "accepted_rows": len(accepted),
            "rejected_rows": len(rejected),
            "category_policy": "UNCLASSIFIED when absent; not fabricated",
        },
    )
