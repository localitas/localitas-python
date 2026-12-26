"""Integration test for human approval: alice's automation asks bob, who
is told, lists it and answers through the other node. Requires the
integration cluster (make integration-cluster-start).
"""
import json
import os
import queue
import time
import unittest

from localitas_client import Approval, LocalitasClient, Param, approval_node
from localitas_client.client import APIError, PubSubWS

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"
BOB_ID = "01KCN0000000000000000000B2"
NOTIFICATIONS = "localitas_global_notifications"


def node_url(n):
    return os.environ[f"INTEG_NODE{n}_URL"]


class TestAutomationApproval(unittest.TestCase):
    def setUp(self):
        self.alice = LocalitasClient(node_url(1)).with_token(INTEG_TOKEN)
        self.bob = LocalitasClient(node_url(2)).with_token(BOB_TOKEN)
        name = f"py_approval_{time.time_ns()}"
        ask = approval_node("approve", "any_node", Approval(
            subject="Ship it?", body="Asked by {{run.id}}.", options=["Ship", "Hold"],
            params={"reason": Param("string", min_length=3, required=True)}, assigned_users=[BOB_ID]))
        self.auto = self.alice._do("POST", "/apps/automation/api/automations", {
            "name": name, "trigger_type": "manual", "trigger_config": {}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "nodes": [ask.to_dict()]},
        })
        self.addCleanup(self.alice._do, "DELETE", f"/apps/automation/api/automations/{self.auto['id']}")

    def told(self):
        """The runs whose approval bob is told waits for him, from now on."""
        channel = f"user:{BOB_ID}"
        noted = self.bob.cache(NOTIFICATIONS).pubsub(channel).last_seq()
        heard = queue.Queue()
        ws = PubSubWS("ws" + node_url(2).removeprefix("http") + f"/apps/cache/ws/{NOTIFICATIONS}", token=BOB_TOKEN)
        self.addCleanup(ws.close)

        def on_msg(msg):
            hint = json.loads(msg["value"])
            if hint.get("type") == "approval":
                heard.put(hint.get("item_id"))
        ws.watch(channel, noted, on_msg)
        return heard

    def test_bob_answers_through_the_other_node(self):
        heard = self.told()
        run = self.alice.automation().trigger(self.auto["id"])
        deadline = time.monotonic() + 120
        while heard.get(timeout=max(0.1, deadline - time.monotonic())) != run["id"]:
            pass
        pending = [p for p in self.bob.automation().list_pending_approvals() if p["run_id"] == run["id"]]
        self.assertEqual(len(pending), 1, pending)
        self.assertEqual((pending[0]["task_id"], pending[0]["subject"], pending[0]["body"]), ("approve", "Ship it?", f"Asked by {run['id']}."))
        self.assertFalse([p for p in self.alice.automation().list_pending_approvals() if p["run_id"] == run["id"]])

        with self.assertRaises(APIError) as short:
            self.bob.automation().respond(run["id"], "approve", ["Hold"], {"reason": "no"})
        self.assertEqual(short.exception.status_code, 400)
        res = self.bob.automation().respond(run["id"], "approve", ["Hold"], {"reason": "wait for QA"})
        out = res["output"]
        self.assertEqual((out["chosen"], out["params"], out["responded_by"], out["timedout"]), (["Hold"], {"reason": "wait for QA"}, BOB_ID, False))
        done = self.alice.automation().wait_for_run(run["id"], timeout=120)
        self.assertEqual(done["status"], "completed")
        with self.assertRaises(APIError) as again:
            self.bob.automation().respond(run["id"], "approve", ["Ship"], {"reason": "changed my mind"})
        self.assertEqual(again.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
