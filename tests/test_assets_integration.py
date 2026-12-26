"""Assets through the Python SDK against the integration cluster, through
both nodes: an update keyed by its Idempotency-Key is recorded once and runs
the asset's consumer; a task naming the asset in its outlets updates it.
Requires the integration cluster (run through core's make
test-localitas-python)."""
import json
import os
import queue
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import AssetTrigger, LocalitasClient, TriggerConfig
from localitas_client.automation import CreateAutomationRequest, DAGConfig, HTTPSettings, http_node
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"


def node(n):
    return LocalitasClient(os.environ[f"INTEG_NODE{n}_URL"]).with_token(INTEG_TOKEN)


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("192.0.2.1", 9))
        return s.getsockname()[0]
    finally:
        s.close()


class AssetsIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.calls = queue.Queue()
        calls = self.calls

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
                if self.path == "/consume":
                    calls.put(json.loads(raw or b"{}"))

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer((lan_ip(), 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://{lan_ip()}:{self.server.server_address[1]}"

    def test_keyed_update_runs_the_consumer_and_a_producer_updates_it(self):
        n1, n2 = node(1).automation(), node(2).automation()
        suffix = str(time.time_ns())
        asset = n1.create_asset(f"py_asset_{suffix}")
        self.addCleanup(lambda: n1.delete_asset(asset["id"]))
        consumer_name = f"py_asset_consumer_{suffix}"
        consumer = n1.create(CreateAutomationRequest(
            name=consumer_name, trigger_type="asset", is_enabled=True,
            trigger_config=TriggerConfig(asset=AssetTrigger(any=[asset["id"]])),
            dag_config=DAGConfig(consumer_name, consumer_name, nodes=[
                http_node("call", "any_node", HTTPSettings(url=self.url + "/consume", method="POST", max_retries=0))])))
        self.addCleanup(lambda: node(1)._do("DELETE", f"/apps/automation/api/automations/{consumer['id']}"))

        key = f"py-load-{suffix}"
        first = n2.emit_asset_event(asset["id"], {"rows": 11}, idempotency_key=key)
        again = n1.emit_asset_event(asset["id"], {"rows": 11}, idempotency_key=key)
        self.assertEqual(again["id"], first["id"])
        with self.assertRaises(APIError) as caught:
            n1.emit_asset_event(asset["id"], {"rows": 12}, idempotency_key=key)
        self.assertEqual(caught.exception.status_code, 409)
        body = self.calls.get(timeout=120)
        self.assertEqual(body["assets"][asset["name"]]["event"]["id"], first["id"])

        producer_name = f"py_asset_producer_{suffix}"
        producer = n1.create(CreateAutomationRequest(
            name=producer_name, trigger_type="manual", is_enabled=True,
            dag_config=DAGConfig(producer_name, producer_name, nodes=[
                http_node("load", "any_node", HTTPSettings(url=self.url + "/load", method="POST", max_retries=0),
                          outlets=[asset["id"]])])))
        self.addCleanup(lambda: node(1)._do("DELETE", f"/apps/automation/api/automations/{producer['id']}"))
        run = n2.trigger(producer["id"])
        done = n1.wait_for_run(run["id"], timeout=120)
        self.assertEqual(done["status"], "completed")
        events = n2.list_asset_events(asset["id"])
        self.assertEqual([(e.get("run_id", ""), e.get("task_id", "")) for e in events], [(run["id"], "load"), ("", "")])
        second = self.calls.get(timeout=120)
        self.assertEqual(second["assets"][asset["name"]]["event"]["run_id"], run["id"])
        detail = n2.get_asset(asset["id"])
        self.assertEqual([p["id"] for p in detail["producers"]], [producer["id"]])
        self.assertEqual([c["id"] for c in detail["consumers"]], [consumer["id"]])


if __name__ == "__main__":
    unittest.main()
