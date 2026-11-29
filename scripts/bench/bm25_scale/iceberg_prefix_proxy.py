#!/usr/bin/env python3
"""Strip the warehouse prefix from Iceberg REST paths, then forward.

lance-namespace's ``iceberg`` impl always calls ``/v1/<warehouse>/...``
(the optional ``{prefix}`` segment of the Iceberg REST spec, which catalogs
such as Polaris and Lakekeeper serve). The reference catalog,
``apache/iceberg-rest-fixture``, only routes the unprefixed paths and
answers ``400 No route for request: POST v1/bench/namespaces`` otherwise
(benchmark run 46235791461).

This proxy rewrites ``/v1/<warehouse>/<rest>`` to ``/v1/<rest>`` and
forwards the request unchanged otherwise: same method, body, headers and
status. It is on the catalog path only (namespace create, table declare,
table describe at open time), never on the query path, so no query latency
goes through it.

Usage: iceberg_prefix_proxy.py <listen-port> <upstream-base-url> <warehouse>
"""

from __future__ import annotations

import sys
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
}


def rewrite(path: str, warehouse: str) -> str:
    """``/v1/<warehouse>/x?q`` -> ``/v1/x?q``; anything else unchanged."""
    head = f"/v1/{warehouse}/"
    if path.startswith(head):
        return "/v1/" + path[len(head):]
    if path == f"/v1/{warehouse}" or path.startswith(f"/v1/{warehouse}?"):
        return "/v1" + path[len(f"/v1/{warehouse}"):]
    return path


def make_handler(upstream: str, warehouse: str):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):  # one line per request on stderr
            sys.stderr.write("proxy " + (fmt % args) + "\n")

        def _forward(self) -> None:
            length = int(self.headers.get("content-length") or 0)
            body = self.rfile.read(length) if length else None
            target = upstream.rstrip("/") + rewrite(self.path, warehouse)
            req = urllib.request.Request(target, data=body, method=self.command)
            for key, value in self.headers.items():
                if key.lower() not in HOP_BY_HOP:
                    req.add_header(key, value)
            try:
                resp = urllib.request.urlopen(req, timeout=120)
                status, headers, payload = resp.status, resp.headers, resp.read()
            except urllib.error.HTTPError as err:
                status, headers, payload = err.code, err.headers, err.read()
            self.send_response(status)
            for key, value in headers.items():
                if key.lower() not in HOP_BY_HOP:
                    self.send_header(key, value)
            self.send_header("content-length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = do_PUT = do_DELETE = _forward

    return Handler


def main(argv: list[str]) -> int:
    if len(argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    port, upstream, warehouse = int(argv[1]), argv[2], argv[3]
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(upstream, warehouse))
    print(f"iceberg prefix proxy :{port} -> {upstream} (strips /v1/{warehouse})", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
