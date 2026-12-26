"""Integration test for params and the trigger's conf and Idempotency-Key:
a keyed trigger sent through both nodes makes one run whose task receives
the rendered params. Requires the integration cluster
(make integration-cluster-start).
"""
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import CreateAutomationRequest, DAGConfig, HTTPSettings, Param, TriggerConfig, http_node
from localitas_client.client import APIError

from tests.test_automation_controls_integration import lan_ip, node


class BodyEndpoint:
    """An endpoint the automation calls: answers at once, keeps each body."""

    def __init__(self):
        self.bodies = []
        ep = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                ep.bodies.append(self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode())
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer((lan_ip(), 0), Handler)
        self.url = f"http://{self.server.server_address[0]}:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


class TestAutomationParams(unittest.TestCase):
    def test_a_keyed_trigger_with_conf_makes_one_run(self):
        n1, n2 = node(1), node(2)
        ep = BodyEndpoint()
        self.addCleanup(ep.close)
        name = f"py_params_{int(time.time() * 1000000)}"
        step = http_node("forecast", "any_node", HTTPSettings(
            url=ep.url + "/forecast", method="POST", max_retries=0, timeout_ms=30000,
            body={"city": "{{params.city}}", "days": "{{params.days}}", "by": "{{run.triggered_by}}"}))
        auto = n1.automation().create(CreateAutomationRequest(
            name, DAGConfig(name, name, [step], params={
                "city": Param("string", default="Paris"),
                "days": Param("integer", default=7, minimum=1, maximum=30),
            }), "manual", TriggerConfig(), is_enabled=True))
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")

        run = n1.automation().trigger(auto["id"], conf={"city": "Lyon"}, idempotency_key=name)
        self.assertEqual(run["event_data"], {"city": "Lyon", "days": 7})
        again = n2.automation().trigger(auto["id"], conf={"city": "Lyon"}, idempotency_key=name)
        self.assertEqual(again["id"], run["id"])
        with self.assertRaises(APIError) as conflict:
            n2.automation().trigger(auto["id"], conf={"city": "Nice"}, idempotency_key=name)
        self.assertEqual(conflict.exception.status_code, 409)
        with self.assertRaises(APIError) as refused:
            n1.automation().trigger(auto["id"], conf={"days": 99})
        self.assertEqual(refused.exception.status_code, 400)
        self.assertIn("over maximum 30", str(refused.exception))
        done = n2.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual(done["status"], "completed")
        self.assertEqual([json.loads(b) for b in ep.bodies], [{"city": "Lyon", "days": "7", "by": "manual"}])


if __name__ == "__main__":
    unittest.main()
