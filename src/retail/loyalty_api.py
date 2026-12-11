"""Read-only synthetic loyalty REST API; binds loopback only."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from retail.file_source import FileStore
from retail.sources import wire_value


def handler(config):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path != "/customers":
                self.send_error(404)
                return
            try:
                query = parse_qs(parsed.query)
                page = int(query.get("page", ["1"])[0])
                size = int(query.get("page_size", ["100"])[0])
                if page < 1 or not 1 <= size <= 500:
                    raise ValueError("Invalid page")
                state = FileStore(config).snapshot()
                members = {r["customer_id"]: r for r in state["masters"]["memberships"]}
                customers = sorted(state["masters"]["customers"], key=lambda r: r["customer_id"])
                rows = []
                for c in customers[(page - 1) * size : (page - 1) * size + size + 1]:
                    m = members.get(c["customer_id"], {})
                    rows.append(
                        {
                            **c,
                            **{
                                k: m.get(k)
                                for k in (
                                    "membership_id",
                                    "enrolled_at",
                                    "tier",
                                    "tier_effective_at",
                                    "points_balance",
                                )
                            },
                        }
                    )
                body = json.dumps(
                    {
                        "page": page,
                        "has_more": len(rows) > size,
                        "data": [{k: wire_value(v) for k, v in row.items()} for row in rows[:size]],
                    }
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except ValueError:
                self.send_error(400)
            except Exception:
                self.send_error(503, "Source unavailable")

    return Handler


def serve(config, port=8765):
    server = ThreadingHTTPServer(("127.0.0.1", port), handler(config))
    try:
        server.serve_forever()
    finally:
        server.server_close()
