"""A real local HTTP server standing in for core in unit tests: it records
every call (method, path, headers, JSON body) and answers each "METHOD /path"
route with a status and a JSON body (and, optionally, headers), or with a
function of the call."""

import json
import queue
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Union


@dataclass
class Call:
    method: str
    path: str
    query: str
    headers: dict
    body: Any


Reply = Union[tuple[int, Any], tuple[int, Any, dict]]
Route = Union[Reply, Callable[[Call], Reply]]


class LocalCore:
    def __init__(self, routes: dict[str, Route] | None = None):
        self.routes: dict[str, Route] = dict(routes or {})
        self.calls: "queue.Queue[Call]" = queue.Queue()
        core = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                core._serve(self)

            def do_POST(self):
                core._serve(self)

            def do_PUT(self):
                core._serve(self)

            def do_DELETE(self):
                core._serve(self)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def next_call(self, timeout: float = 5) -> Call:
        return self.calls.get(timeout=timeout)

    def _serve(self, h: BaseHTTPRequestHandler):
        path, _, query = h.path.partition("?")
        length = int(h.headers.get("Content-Length", 0))
        raw = h.rfile.read(length) if length else b""
        headers = {k.lower(): v for k, v in h.headers.items()}
        # A body that is not JSON (a YAML document) is kept as its text.
        text = "json" not in headers.get("content-type", "json")
        call = Call(h.command, path, query, headers,
                    (raw.decode() if text else json.loads(raw)) if raw else None)
        route = self.routes.get(f"{h.command} {path}", (404, {"error": "not found"}))
        reply = route(call) if callable(route) else route
        status, body = reply[0], reply[1]
        headers = reply[2] if len(reply) > 2 else {}
        self.calls.put(call)
        # An answer given as bytes is sent as is, a YAML document.
        content_type = "application/yaml" if isinstance(body, bytes) else "application/json"
        data = body if isinstance(body, bytes) else (b"" if body is None else json.dumps(body).encode())
        h.send_response(status)
        for name, value in headers.items():
            h.send_header(name, value)
        h.send_header("Content-Type", content_type)
        h.send_header("Content-Length", str(len(data)))
        h.end_headers()
        h.wfile.write(data)
