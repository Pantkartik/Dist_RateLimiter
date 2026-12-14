import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import serve


class Fake(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        body = b"distlimiter_requests_total{decision=\"allowed\"} 7\n"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def start(server):
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class ServeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fake = start(HTTPServer(("127.0.0.1", 0), Fake))
        url = f"http://127.0.0.1:{cls.fake.server_port}/metrics"
        cls.dash = start(serve.make_server("127.0.0.1", 0, {"svc": url, "down": "http://127.0.0.1:1/metrics"}, "test label"))
        cls.base = f"http://127.0.0.1:{cls.dash.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.fake.shutdown()
        cls.dash.shutdown()

    def get(self, path):
        try:
            with urllib.request.urlopen(self.base + path) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    def test_info_lists_targets_and_label(self):
        code, body = self.get("/api/info")
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body), {"label": "test label", "targets": ["svc", "down"]})

    def test_proxies_a_configured_target(self):
        code, body = self.get("/api/metrics?target=svc")
        self.assertEqual(code, 200)
        self.assertIn("allowed", body)

    def test_refuses_a_target_that_was_not_configured(self):
        self.assertEqual(self.get("/api/metrics?target=http://127.0.0.1:1/")[0], 404)
        self.assertEqual(self.get("/api/metrics")[0], 404)

    def test_unreachable_target_is_a_502_not_a_crash(self):
        self.assertEqual(self.get("/api/metrics?target=down")[0], 502)

    def test_serves_the_page(self):
        code, body = self.get("/")
        self.assertEqual(code, 200)
        self.assertIn("DistLimiter dashboard", body)


if __name__ == "__main__":
    unittest.main()
