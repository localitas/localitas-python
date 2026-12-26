"""Integration tests for automation's operator controls: a run marked
failed, a task cleared and marked, a rerun, the runs listed. Requires the
integration cluster (make integration-cluster-start).
"""
import os
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import LocalitasClient
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"


def node(n):
    return LocalitasClient(os.environ[f"INTEG_NODE{n}_URL"]).with_token(INTEG_TOKEN)


def lan_ip():
    """This machine's LAN address: core refuses a loopback URL, which names
    whichever node runs the call."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("192.0.2.1", 9))
        return s.getsockname()[0]
    finally:
        s.close()


class HeldEndpoint:
    """An endpoint the automation calls: each call is held until released;
    a call its caller gives up is reported."""

    def __init__(self):
        self.calls = threading.Semaphore(0)
        self.gone = threading.Semaphore(0)
        self.release = threading.Event()
        held = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                held.calls.release()
                while not held.release.wait(0.05):
                    if self._caller_left():
                        held.gone.release()
                        return
                body = b"{}"
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _caller_left(self):
                self.connection.setblocking(False)
                try:
                    return self.connection.recv(1, socket.MSG_PEEK) == b""
                except BlockingIOError:
                    return False
                except OSError:
                    return True
                finally:
                    self.connection.setblocking(True)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer((lan_ip(), 0), Handler)
        self.url = f"http://{self.server.server_address[0]}:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.release.set()
        self.server.shutdown()


def await_sem(test, sem, what):
    test.assertTrue(sem.acquire(timeout=120), f"never: {what}")


def latest(run, task):
    tries = [s for s in run.get("steps") or [] if s["node_id"] == task]
    return max(tries, key=lambda s: s["try_number"]) if tries else None


class TestAutomationControls(unittest.TestCase):
    def setUp(self):
        self.n1, self.n2 = node(1), node(2)
        self.ep = HeldEndpoint()
        self.addCleanup(self.ep.close)
        name = f"py_controls_{int(time.time() * 1000000)}"
        call = lambda path, ms: {"url": self.ep.url + path, "method": "POST", "max_retries": 0, "timeout_ms": ms}  # noqa: E731
        self.auto = self.n1._do("POST", "/apps/automation/api/automations", {
            "name": name, "description": "python sdk controls test", "trigger_type": "manual", "trigger_config": {},
            "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "description": "", "nodes": [
                {"node_id": "work", "node_type": "http-api", "execution_strategy": "any_node", "metadata": call("/work", 600000)},
                {"node_id": "after", "node_type": "http-api", "execution_strategy": "any_node", "dependencies": ["work"],
                 "metadata": call("/after", 30000)},
            ]},
        })
        self.addCleanup(self.n1._do, "DELETE", f"/apps/automation/api/automations/{self.auto['id']}")

    def test_mark_clear_mark_and_rerun(self):
        run = self.n2.automation().trigger(self.auto["id"])
        await_sem(self, self.ep.calls, "work's call")
        marked = self.n2.automation().set_run_state(run["id"], "failed", "stuck")
        self.assertEqual((marked["status"], marked["try_number"]), ("failed", 1))
        self.assertTrue(marked["error"].endswith(": stuck"), marked["error"])
        await_sem(self, self.ep.gone, "the held call given up")
        got = self.n1.automation().get_run(run["id"])
        self.assertEqual((latest(got, "work")["status"], latest(got, "after")["status"]), ("failed", "skipped"))
        with self.assertRaises(APIError) as refused:
            self.n1.automation().set_run_state(run["id"], "failed")
        self.assertEqual(refused.exception.status_code, 409)
        with self.assertRaises(APIError) as unknown:
            self.n1.automation().set_task_state(run["id"], "nope", "success")
        self.assertEqual(unknown.exception.status_code, 404)

        self.ep.release.set()
        cleared = self.n1.automation().clear(run["id"], ["work"], downstream=True, reason="by hand")
        self.assertEqual(cleared["cleared"], ["work", "after"])
        self.assertEqual(cleared["run"]["try_number"], 2)
        done = self.n2.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual((done["status"], done["try_number"]), ("completed", 2))

        failed = self.n2.automation().set_task_state(run["id"], "after", "failed", reason="bad output")
        self.assertEqual((failed["status"], failed["try_number"]), ("failed", 2))
        self.n1.automation().rerun(run["id"], "failed")
        again = self.n1.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual((again["status"], again["try_number"]), ("completed", 3))
        runs = self.n2.automation().list_runs(self.auto["id"], limit=10)
        self.assertEqual([(r["id"], r["try_number"]) for r in runs], [(run["id"], 3)])


if __name__ == "__main__":
    unittest.main()
