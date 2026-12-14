#!/usr/bin/env python3
"""Serves the dashboard page and a same-origin proxy to the /metrics of the configured services.

    python3 dashboard/serve.py --target spring=http://localhost:8080/metrics --target fastapi=http://localhost:8000/metrics

Only the named targets can be fetched (there is no open proxy), and it binds to 127.0.0.1 by default. Standard library only.
"""
import argparse
import json
import os
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))


def make_handler(targets, label):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # quiet
            pass

        def _send(self, code, body, ctype):
            data = body if isinstance(body, bytes) else body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            url = urlparse(self.path)
            if url.path in ("/", "/index.html"):
                with open(os.path.join(HERE, "index.html"), "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
            elif url.path == "/api/info":
                self._send(200, json.dumps({"label": label, "targets": list(targets)}), "application/json")
            elif url.path == "/api/metrics":
                name = parse_qs(url.query).get("target", [""])[0]
                if name not in targets:
                    self._send(404, "unknown target", "text/plain")
                    return
                try:
                    with urllib.request.urlopen(targets[name], timeout=2) as r:
                        self._send(200, r.read(), "text/plain; version=0.0.4")
                except (urllib.error.URLError, OSError) as e:
                    self._send(502, f"{name} unreachable: {e}", "text/plain")
            else:
                self._send(404, "not found", "text/plain")

    return Handler


def make_server(host, port, targets, label):
    return ThreadingHTTPServer((host, port), make_handler(targets, label))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", action="append", default=[], metavar="NAME=URL", help="a /metrics endpoint to read")
    ap.add_argument("--port", type=int, default=8099)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--label", default=None, help="banner text; say where the numbers come from")
    a = ap.parse_args()
    if not a.target:
        ap.error("give at least one --target NAME=URL")
    targets = dict(t.split("=", 1) for t in a.target)
    label = a.label or "Live metrics from: " + ", ".join(targets.values())
    srv = make_server(a.host, a.port, targets, label)
    print(f"dashboard on http://{a.host}:{a.port}/  (targets: {', '.join(targets)})")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
