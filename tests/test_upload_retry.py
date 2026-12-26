import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import LocalitasClient
from localitas_client.client import APIError

UPLOADS = "/apps/filesystem/api/uploads"


class TusServer:
    """core's upload protocol for one upload, answering 409 "the upload is
    being written" to the first held_patches PATCHes and held_heads HEADs,
    as core does while a dropped PATCH still holds the upload, and
    head_status, when set, to every HEAD."""

    def __init__(self, held_patches=0, held_heads=0, head_status=0):
        self.held_patches, self.held_heads, self.head_status = held_patches, held_heads, head_status
        self.got, self.length, self.calls = b"", 0, []
        self.lock = threading.Lock()
        tus = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self, status, headers=None, body=b""):
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)

            def handle_one(self):
                with tus.lock:
                    tus.calls.append(self.command)
                    if self.command != "GET" and self.headers.get("Tus-Resumable") != "1.0.0":
                        return self.answer(412, body=b"Tus-Resumable is required")
                    if self.command == "POST" and self.path == UPLOADS:
                        tus.length = int(self.headers["Upload-Length"])
                        return self.answer(201, {"Location": UPLOADS + "/u1"})
                    if self.command == "HEAD" and self.path == UPLOADS + "/u1":
                        if tus.head_status:
                            return self.answer(tus.head_status)
                        if tus.held_heads:
                            tus.held_heads -= 1
                            return self.answer(409)
                        return self.answer(200, {"Upload-Offset": str(len(tus.got)), "Upload-Length": str(tus.length)})
                    if self.command == "PATCH" and self.path == UPLOADS + "/u1":
                        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                        if tus.held_patches:
                            tus.held_patches -= 1
                            return self.answer(409, body=b"the upload is held by another request that has not let go; try again")
                        if self.headers.get("Upload-Offset") != str(len(tus.got)):
                            return self.answer(409, {"Upload-Offset": str(len(tus.got))}, b"wrong offset")
                        tus.got += body
                        headers = {"Upload-Offset": str(len(tus.got))}
                        if len(tus.got) == tus.length:
                            headers["Localitas-Node-Id"] = "n1"
                        return self.answer(204, headers)
                    if self.command == "GET" and self.path == "/apps/filesystem/api/nodes/n1":
                        node = json.dumps({"id": "n1", "name": "held.bin", "size": len(tus.got)}).encode()
                        return self.answer(200, {"Content-Type": "application/json"}, node)
                    return self.answer(404, body=b"404 page not found")

            do_POST = do_HEAD = do_PATCH = do_GET = handle_one

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def seen(self):
        with self.lock:
            return " ".join(self.calls)


class TestUploadWhileHeld(unittest.TestCase):
    def serve(self, **kw):
        tus = TusServer(**kw)
        self.addCleanup(tus.close)
        return tus

    def test_a_request_refused_while_the_upload_is_held_is_tried_again(self):
        tus = self.serve(held_patches=1, held_heads=1)
        data = b"held upload " * 100
        node = LocalitasClient(tus.url).upload_file("root", "held.bin", data, chunk_bytes=500)
        self.assertEqual(node["id"], "n1")
        self.assertEqual(tus.got, data)
        self.assertEqual(tus.seen(), "POST PATCH HEAD HEAD PATCH PATCH PATCH GET")

    def test_an_upload_held_past_the_retries_fails(self):
        tus = self.serve(held_patches=1, head_status=409)
        with self.assertRaises(APIError) as held:
            LocalitasClient(tus.url).upload_file("root", "held.bin", b"held", retries=2)
        self.assertEqual((held.exception.method, held.exception.status_code), ("HEAD", 409))
        self.assertEqual(tus.seen(), "POST PATCH HEAD HEAD")

    def test_an_upload_gone_is_not_tried_again(self):
        for status in (404, 410):
            with self.subTest(status=status):
                tus = self.serve(held_patches=1, head_status=status)
                with self.assertRaises(APIError) as gone:
                    LocalitasClient(tus.url).upload_file("root", "held.bin", b"held")
                self.assertEqual((gone.exception.method, gone.exception.status_code), ("HEAD", status))
                self.assertIn("start it again", str(gone.exception))
                self.assertEqual(tus.seen(), "POST PATCH HEAD")


if __name__ == "__main__":
    unittest.main()
