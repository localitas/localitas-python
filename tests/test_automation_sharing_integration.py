"""Sharing through the Python SDK against the integration cluster: alice
shares her automation with bob at read through one node; through the other
bob lists it shared with him and is refused a trigger; given write, his
trigger runs; the grant removed, nothing is shared with him. Requires the
integration cluster (run through core's make test-localitas-python)."""
import os
import time
import unittest

from localitas_client import SHARE_READ, SHARE_WRITE, LocalitasClient
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"
BOB_ID = "01KCN0000000000000000000B2"


def node_url(n):
    return os.environ[f"INTEG_NODE{n}_URL"]


class TestAutomationSharing(unittest.TestCase):
    def setUp(self):
        self.alice = LocalitasClient(node_url(1)).with_token(INTEG_TOKEN)
        self.bob = LocalitasClient(node_url(2)).with_token(BOB_TOKEN)
        name = f"py_shared_{time.time_ns()}"
        self.auto = self.alice._do("POST", "/apps/automation/api/automations", {
            "name": name, "trigger_type": "manual", "trigger_config": {}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "nodes": [{
                "node_id": "call", "node_type": "http-api", "execution_strategy": "any_node",
                "metadata": {"url": "/apps/automation/api/scheduler", "method": "GET", "max_retries": 0, "timeout_ms": 30000}}]},
        })
        self.addCleanup(self.alice._do, "DELETE", f"/apps/automation/api/automations/{self.auto['id']}")

    def shared_level(self):
        for a in self.bob.automation().list_shared():
            if a["id"] == self.auto["id"]:
                return a["access"]
        return None

    def test_read_then_write_then_unshared(self):
        aid = self.auto["id"]
        self.alice.automation().share(aid, BOB_ID, SHARE_READ)
        self.assertEqual(self.shared_level(), "read")
        with self.assertRaises(APIError) as cm:
            self.bob.automation().trigger(aid)
        self.assertEqual(cm.exception.status_code, 403)

        self.alice.automation().share(aid, BOB_ID, SHARE_WRITE)
        run = self.bob.automation().trigger(aid)
        done = self.bob.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual(done["status"], "completed")
        grants = self.alice.automation().shares(aid)["shares"]
        self.assertEqual([(g["user_id"], g["level"]) for g in grants], [(BOB_ID, "write")])

        self.alice.automation().unshare(aid, BOB_ID)
        self.assertIsNone(self.shared_level())


if __name__ == "__main__":
    unittest.main()
