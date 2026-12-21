"""Whether each node's app instances take requests, read from any node."""

import unittest

from localitas_client import LocalitasClient
from tests.local_core import LocalCore

NODES = {"nodes": [
    {"node_id": "node-1", "version": 3, "instances": [
        {"app": "weather", "node_id": "node-1", "ready": False, "reason": "health check answered 503 Service Unavailable",
         "failed_checks": 1, "failed_calls": 0, "history": []}]},
    {"node_id": "node-2", "version": 0, "instances": [], "error": "not answering: connection refused"},
]}


class TestSupervision(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({"GET /api/system/supervision": (200, NODES)})
        self.addCleanup(self.core.close)
        self.client = LocalitasClient(self.core.url, "lt_admin")

    def test_reads_every_nodes_instances(self):
        nodes = self.client.supervision()
        self.assertEqual(self.core.next_call().path, "/api/system/supervision")
        self.assertFalse(nodes[0]["instances"][0]["ready"])
        self.assertIn("503", nodes[0]["instances"][0]["reason"])
        self.assertIn("not answering", nodes[1]["error"])


if __name__ == "__main__":
    unittest.main()
