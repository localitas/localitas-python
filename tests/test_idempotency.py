"""with_idempotency_key against a real local HTTP server; no cluster
needed."""

import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import LocalitasClient


class _Recorder(BaseHTTPRequestHandler):
    seen: list = []

    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        type(self).seen.append((f"{self.command} {self.path}", self.headers.get("Idempotency-Key") or ""))
        body = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = do_PUT = do_DELETE = _answer

    def log_message(self, *args):
        pass


class TestWithIdempotencyKey(unittest.TestCase):
    def setUp(self):
        _Recorder.seen = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Recorder)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def test_the_key_goes_on_writes_never_on_reads_and_the_client_it_came_from_sends_none(self):
        plain = LocalitasClient(self.url, "tok")
        keyed = plain.with_idempotency_key("order-42")
        self.assertEqual(keyed.token, "tok")
        self.assertEqual(plain.idempotency_key, "")
        keyed.sql_exec("db1", "INSERT INTO t VALUES (1)")
        keyed.delete_database("db1")
        keyed.get_database("db1")
        keyed.ingest_dogstatsd("m:1|c")
        keyed._do("POST", "/own", {}, headers={"Idempotency-Key": "its-own"})
        plain.sql_exec("db1", "INSERT INTO t VALUES (1)")
        self.assertEqual(_Recorder.seen, [
            ("POST /apps/data/api/databases/db1/exec", "order-42"),
            ("DELETE /apps/data/api/databases/db1", "order-42"),
            ("GET /apps/data/api/databases/db1", ""),
            ("POST /apps/tsdb/api/ingest", "order-42"),
            ("POST /own", "its-own"),
            ("POST /apps/data/api/databases/db1/exec", ""),
        ])


if __name__ == "__main__":
    unittest.main()
