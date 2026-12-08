"""Bounded live REST acquisition; all HTTP bodies are retained, even errors."""

import base64
import hashlib
import json
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from retail.delivery import publish
from retail.validation import ContractError


def fetch_json(url, user_agent, attempts=3, opener=urlopen, sleeper=time.sleep):
    parsed = urlparse(url)
    if parsed.scheme != "https" and not (
        parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost"}
    ):
        raise ContractError("API URL must use HTTPS or local loopback HTTP")
    records = []
    for attempt in range(1, attempts + 1):
        fetched = datetime.now(timezone.utc).isoformat()
        status, body, headers = None, "", {}
        raw_bytes = b""
        try:
            with opener(
                Request(url, headers={"User-Agent": user_agent, "Accept": "application/json"}),
                timeout=20,
            ) as response:
                status = response.status
                headers = dict(response.headers)
                raw_bytes = response.read()
                body = raw_bytes.decode("utf-8", errors="replace")
        except HTTPError as error:
            raw_bytes = error.read()
            status, body, headers = (
                error.code,
                raw_bytes.decode("utf-8", errors="replace"),
                dict(error.headers),
            )
        except (URLError, TimeoutError) as error:
            body = json.dumps({"transport_error": type(error).__name__})
        records.append(
            {
                "request_id": hashlib.sha256(f"{url}:{fetched}:{attempt}".encode()).hexdigest(),
                "source_system": "OPEN_FOOD_FACTS" if "openfoodfacts.org" in url else "LOYALTY_API",
                "url": url,
                "attempt": attempt,
                "http_status": status,
                "body_text": body,
                "body_base64": base64.b64encode(raw_bytes).decode(),
                "fetched_at": fetched,
            }
        )
        if status is not None and status < 429 and status not in {500, 502, 503, 504}:
            break
        if attempt < attempts:
            try:
                delay = float(headers.get("Retry-After", 0))
            except ValueError:
                delay = 0
            sleeper(min(max(delay, 5 * 2 ** (attempt - 1)), 60))
    return records


def fetch_products(
    barcodes,
    output,
    user_agent="PS07Retail/0.2 (read-only educational project)",
    opener=urlopen,
    sleeper=time.sleep,
):
    import re

    if not 1 <= len(barcodes) <= 20 or any(
        not re.fullmatch(r"(?:\d{8}|\d{12,14})", x) for x in barcodes
    ):
        raise ContractError("Use 1–20 validated string barcodes per bounded API run")
    records = []
    for number, barcode in enumerate(barcodes):
        if number:
            sleeper(5)
        records.extend(
            fetch_json(
                f"https://world.openfoodfacts.org/api/v3.6/product/{barcode}.json",
                user_agent,
                opener=opener,
                sleeper=sleeper,
            )
        )
    success = all(
        any(r["http_status"] == 200 and f"/{barcode}.json" in r["url"] for r in records)
        for barcode in barcodes
    )
    return publish(
        output,
        {"api_product_responses": records},
        {
            "kind": "LIVE_REST_API",
            "status": "SUCCEEDED" if success else "PARTIAL_OR_FAILED",
            "requested_products": len(barcodes),
        },
    )


def replay_product_cache(path, output):
    # Cache replay preserves every old captured response, including bad-name/error cases.
    from pathlib import Path

    records = []
    for number, line in enumerate(Path(path).read_text(encoding="utf-8-sig").splitlines(), 1):
        if line.strip():
            item = json.loads(line)
            records.append(
                {
                    "source_system": "OPEN_FOOD_FACTS",
                    "request_id": f"cached:{number}",
                    "capture_mode": "CACHED_RESPONSE_REPLAY",
                    "original_capture": item,
                }
            )
    return publish(
        output,
        {"api_product_responses": records},
        {"kind": "CACHED_REST_RESPONSES", "live_calls": 0},
    )


def fetch_loyalty(base_url, output, opener=urlopen):
    records = []
    complete = False
    for page in range(1, 1001):
        attempts = fetch_json(
            f"{base_url.rstrip('/')}/customers?page={page}&page_size=500",
            "PS07Retail/0.2",
            opener=opener,
        )
        records.extend(attempts)
        last = attempts[-1]
        if last["http_status"] != 200:
            break
        try:
            body = json.loads(last["body_text"])
            if not isinstance(body["data"], list) or not isinstance(body["has_more"], bool):
                break
        except (ValueError, KeyError, TypeError):
            break
        if not body["has_more"]:
            complete = True
            break
    return publish(
        output,
        {"api_customer_membership": records},
        {
            "kind": "LIVE_LOYALTY_REST_API",
            "status": "SUCCEEDED" if complete else "PARTIAL_OR_FAILED",
        },
    )
