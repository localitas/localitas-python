"""Params, timeouts and the trigger's conf and Idempotency-Key: what the SDK
builds and sends, against a local HTTP server standing in for core."""
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from localitas_client import (
    CreateAutomationRequest, DAGConfig, DAGNode, HTTPSettings, LocalitasClient, Param, TriggerConfig, http_node,
)


class Recorder(HTTPServer):
    def __init__(self):
        self.calls = []
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
                recorder.calls.append((self.path, self.headers.get("Idempotency-Key"), self.headers.get("Content-Type"), body))
                out = b'{"id":"run_1","status":"queued","event_data":{"city":"Lyon","days":7}}'
                self.send_response(202)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def log_message(self, *args):
                pass

        super().__init__(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class TestTrigger(unittest.TestCase):
    def test_sends_the_conf_and_the_key(self):
        srv = Recorder()
        self.addCleanup(srv.shutdown)
        c = LocalitasClient(f"http://127.0.0.1:{srv.server_address[1]}").with_token("t")
        run = c.automation().trigger("auto/1", conf={"city": "Lyon"}, idempotency_key="order-7", trigger_info="by hand")
        self.assertEqual(run["event_data"], {"city": "Lyon", "days": 7})
        c.automation().trigger("a2", conf={"days": 3})
        c.automation().trigger("a3")
        self.assertEqual(srv.calls[0][:3], ("/apps/automation/api/automations/auto%2F1/trigger", "order-7", "application/json"))
        self.assertEqual(json.loads(srv.calls[0][3]), {"trigger_info": "by hand", "conf": {"city": "Lyon"}})
        self.assertEqual(srv.calls[1][1], None)
        self.assertEqual(json.loads(srv.calls[1][3]), {"conf": {"days": 3}})
        self.assertEqual((srv.calls[2][1], srv.calls[2][3]), (None, ""))


class TestTypes(unittest.TestCase):
    def node(self, **task):
        return http_node("a", "any_node", HTTPSettings(url="/apps/x/api/y", method="POST"), **task)

    def test_new_settings_encode(self):
        n = self.node(retries=3, retry_delay="10s", retry_exponential_backoff=2, max_retry_delay="5m", execution_timeout="90s")
        d = n.to_dict()
        self.assertEqual((d["retry_exponential_backoff"], d["max_retry_delay"], d["execution_timeout"]), (2, "5m", "90s"))
        dag = DAGConfig("d", "d", [n], params={
            "city": Param("string", default="Paris", max_length=40),
            "days": Param("integer", default=7, minimum=1, maximum=30),
            "who": Param("string", required=True),
            "flag": Param("boolean", default=False),
        })
        params = dag.to_dict()["params"]
        self.assertEqual(params["city"], {"type": "string", "default": "Paris", "max_length": 40})
        self.assertEqual(params["days"], {"type": "integer", "default": 7, "minimum": 1, "maximum": 30})
        self.assertEqual(params["who"], {"type": "string", "required": True})
        self.assertEqual(params["flag"], {"type": "boolean", "default": False})
        t = TriggerConfig(max_active_tasks=4, dagrun_timeout="2h").to_dict()
        self.assertEqual(t, {"max_active_tasks": 4, "dagrun_timeout": "2h"})
        req = CreateAutomationRequest("x", dag, "manual", TriggerConfig(dagrun_timeout="1h"))
        self.assertEqual(req.to_dict()["dag_config"]["params"]["days"]["maximum"], 30)

    def test_refuses_what_core_refuses(self):
        for kwargs, err in [
            ({"retry_exponential_backoff": 0.5}, ValueError),
            ({"retry_exponential_backoff": 11}, ValueError),
            ({"retry_exponential_backoff": True}, ValueError),
            ({"max_retry_delay": "soon"}, ValueError),
            ({"execution_timeout": "5 minutes"}, ValueError),
        ]:
            with self.assertRaises(err, msg=kwargs):
                self.node(**kwargs)
        for reserved in ("params", "run", "event"):
            with self.assertRaises(ValueError):
                DAGNode(reserved, "http-api")
        with self.assertRaises(ValueError):
            Param("date")
        with self.assertRaises(ValueError):
            DAGConfig("d", "d", [self.node()], params={"has-dash": Param("string")})
        with self.assertRaises(TypeError):
            DAGConfig("d", "d", [self.node()], params={"x": {"type": "string"}})
        with self.assertRaises(ValueError):
            TriggerConfig(max_active_tasks=1001)
        with self.assertRaises(ValueError):
            TriggerConfig(dagrun_timeout="later")


if __name__ == "__main__":
    unittest.main()
