"""Read-only synthetic loyalty REST API; binds loopback only."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from retail.sources import connect_source, wire_value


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
                with connect_source(config) as source:
                    rows = source._rows(
                        """SELECT c.*,m.membership_id,m.enrolled_at,m.tier,
                    m.tier_effective_at,m.points_balance FROM dbo.customer c
                    LEFT JOIN dbo.loyalty_membership m ON m.customer_id=c.customer_id
                    ORDER BY c.customer_id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY;""",
                        (page - 1) * size,
                        size + 1,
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
