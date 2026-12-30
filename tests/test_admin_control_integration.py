"""An admin of the cluster fixes a person's automation through the Python
SDK on the integration cluster: bob makes one through one node; through
the other alice, an admin, finds it in Everyone's with bob as its owner,
opens it under admin control and starts it, the run acting as bob; the
audit log holds what she did, bob reads it through my_audit, and bob may
not read the whole log. Requires the integration cluster (run through
core's make test-localitas-python)."""
import os
import time
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"
ALICE_ID = "01KCN0000000000000000000A1"
BOB_ID = "01KCN0000000000000000000B2"


def node_url(n):
    return os.environ[f"INTEG_NODE{n}_URL"]


class TestAdminControl(unittest.TestCase):
    def setUp(self):
        self.alice = LocalitasClient(node_url(2)).with_token(INTEG_TOKEN)
        self.bob = LocalitasClient(node_url(1)).with_token(BOB_TOKEN)
        name = f"py_admin_control_{time.time_ns()}"
        self.auto = self.bob._do("POST", "/apps/automation/api/automations", {
            "name": name, "trigger_type": "manual", "trigger_config": {}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "nodes": [{
                "node_id": "call", "node_type": "http-api", "execution_strategy": "any_node",
                "metadata": {"url": "/apps/automation/api/scheduler", "method": "GET", "max_retries": 0, "timeout_ms": 30000}}]},
        })
        self.addCleanup(self.bob._do, "DELETE", f"/apps/automation/api/automations/{self.auto['id']}")

    def test_an_admin_fixes_bobs_automation(self):
        aid = self.auto["id"]
        everyone = {a["id"]: a for a in self.alice.automation().list_everyones()}
        self.assertIn(aid, everyone)
        self.assertEqual(everyone[aid]["owner"]["id"], BOB_ID)
        self.assertEqual(everyone[aid]["owner"]["state"], "active")
        self.assertNotIn(aid, {a["id"] for a in self.alice.automation().list_everyones(away_only=True)})

        seen = self.alice.automation().get(aid)
        self.assertTrue(seen.get("admin_control"))
        self.assertEqual(seen["access"], "admin")
        run = self.alice.automation().trigger(aid)
        done = self.alice.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual(done["owner_id"], BOB_ID)

        entries = self.alice.audit_log(app="automation", resource_id=aid)["entries"]
        self.assertEqual({e["action"] for e in entries} >= {"automation.view", "automation.trigger"}, True)
        self.assertTrue(all(e["actor_id"] == ALICE_ID and e["owner_id"] == BOB_ID for e in entries))
        self.assertEqual(len(self.bob.my_audit(resource_id=aid)["entries"]), len(entries))
        with self.assertRaises(APIError) as cm:
            self.bob.audit_log()
        self.assertEqual(cm.exception.status_code, 403)

    def test_disabling_is_an_admins_and_refused_for_oneself(self):
        """Disabling: bob (no admin) is refused, alice disabling herself or
        no one is refused; people are listed with their state. (Disabling a
        person is shown end to end by the Go SDK's suite, which runs alone:
        the Python suites may run beside others using bob's token.)"""
        with self.assertRaises(APIError) as cm:
            self.bob.disable_user(ALICE_ID)
        self.assertEqual(cm.exception.status_code, 403)
        for who in (ALICE_ID, "01KCN00000000000000000NONE"):
            with self.assertRaises(APIError) as cm:
                self.alice.disable_user(who)
            self.assertEqual(cm.exception.status_code, 409)
        with self.assertRaises(APIError) as cm:
            self.alice.enable_user(BOB_ID)
        self.assertEqual(cm.exception.status_code, 409)
        self.assertIn(BOB_ID, {u["id"] for u in self.alice.list_users() if not u.get("disabled_at")})


if __name__ == "__main__":
    unittest.main()
