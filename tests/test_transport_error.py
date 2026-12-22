"""A call core gives no answer to raises TransportError naming the call, the
node it went to and why, and is sent once: a write that ends so may have
been applied. Real sockets: a port nobody listens on, a server that drops
the connection, one that never answers."""

import socket
import threading
import unittest

from localitas_client import LocalitasClient, TransportError


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """A TCP server that reads each request and then, per answer, closes the
    connection without a word ("drop") or holds it unanswered ("hold")."""

    def __init__(self, answer: str):
        self.answer = answer
        self.requests = 0
        self.held = []
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen()
        self.url = f"http://127.0.0.1:{self.sock.getsockname()[1]}"
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
            head, _, body = data.partition(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n"):
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value)
            while len(body) < length:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                body += chunk
            self.requests += 1
            if self.answer == "drop":
                conn.close()
            else:
                self.held.append(conn)

    def close(self) -> None:
        self.sock.close()
        for conn in self.held:
            conn.close()


class TestTransportError(unittest.TestCase):
    def test_a_refused_connection_names_the_call_and_the_node(self):
        url = f"http://127.0.0.1:{free_port()}"
        with self.assertRaises(TransportError) as raised:
            LocalitasClient(url, "t").sql_exec("db1", "INSERT INTO t (v) VALUES (?)", 1)
        e = raised.exception
        self.assertEqual(e.method, "POST")
        self.assertEqual(e.url, f"{url}/apps/data/api/databases/db1/exec")
        self.assertIsInstance(e.reason, ConnectionRefusedError)
        self.assertTrue(str(e).startswith(f"POST {url}/apps/data/api/databases/db1/exec: "), str(e))
        self.assertIn("refused", str(e))

    def test_a_dropped_connection_names_the_call_and_is_not_sent_again(self):
        server = Server("drop")
        self.addCleanup(server.close)
        with self.assertRaises(TransportError) as raised:
            LocalitasClient(server.url, "t").cache("c").set("k", "v")
        e = raised.exception
        self.assertEqual(e.method, "PUT")
        self.assertEqual(e.url, f"{server.url}/apps/cache/api/caches/c/keys/k")
        self.assertIsInstance(e.reason, ConnectionResetError)
        self.assertEqual(server.requests, 1)

    def test_an_unanswered_call_names_the_call_once_its_time_is_up(self):
        server = Server("hold")
        self.addCleanup(server.close)
        with self.assertRaises(TransportError) as raised:
            LocalitasClient(server.url, "t")._do("POST", "/apps/vault/api/credentials", {"name": "n"}, timeout=0.3)
        e = raised.exception
        self.assertEqual(str(e), f"POST {server.url}/apps/vault/api/credentials: timed out")
        self.assertIsInstance(e.reason, TimeoutError)
        self.assertEqual(server.requests, 1)

    def test_wait_ready_still_waits_for_a_node_that_refuses(self):
        client = LocalitasClient(f"http://127.0.0.1:{free_port()}", "t")
        stop = threading.Event()
        threading.Timer(0.5, stop.set).start()
        self.assertFalse(client.wait_ready(stop=stop))


if __name__ == "__main__":
    unittest.main()
