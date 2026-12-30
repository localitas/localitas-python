"""AutomationClient's backfill calls against a real local HTTP server standing
in for core's backfill routes."""
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError
from tests.local_core import LocalCore

ONE = {"id": "backfill_1", "automation_id": "auto_1", "from": "2026-12-01T00:00:00Z", "to": "2026-12-01T09:00:00Z",
       "reprocess": "failed", "max_active_runs": 2, "reverse": True, "state": "running",
       "progress": {"slots": 10, "made": 9, "queued": 7, "running": 2, "skipped": 1}}


class BackfillTest(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "POST /apps/automation/api/automations/auto_1/backfills": (201, ONE),
            "GET /apps/automation/api/automations/auto_1/backfills": (200, [ONE]),
            "GET /apps/automation/api/backfills/backfill_1": (200, ONE),
            "POST /apps/automation/api/backfills/backfill_1/pause": (200, dict(ONE, state="paused", is_paused=True)),
            "POST /apps/automation/api/backfills/backfill_1/unpause": (200, ONE),
            "POST /apps/automation/api/backfills/backfill_1/cancel": (409, {"error": "the backfill has completed or was cancelled"}),
            "POST /apps/automation/api/automations/auto_1/backfills/dry_run": (200, {
                "automation_id": "auto_1", "reprocess": "failed", "reverse": True, "total": 2, "skipped": 1,
                "slots": [{"logical_time": "2026-12-01T09:00:00Z", "action": "create"},
                          {"logical_time": "2026-12-01T03:00:00Z", "action": "reprocess", "run_id": "run_3"}]}),
            "POST /apps/automation/api/automations/auto_2/backfills/dry_run": (400, {"error": "bad backfill: from is after to"}),
        })
        self.addCleanup(self.core.close)
        self.a = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_create_sends_the_range_and_its_settings(self):
        b = self.a.create_backfill("auto_1", "2026-12-01T00:00:00Z", "2026-12-01T09:00:00Z", reprocess="failed",
                                   max_active_runs=2, reverse=True, conf={"region": "eu"})
        self.assertEqual(b["id"], "backfill_1")
        self.assertEqual(b["progress"]["made"], 9)
        call = self.core.next_call()
        self.assertEqual((call.method, call.path), ("POST", "/apps/automation/api/automations/auto_1/backfills"))
        self.assertEqual(call.body, {"from": "2026-12-01T00:00:00Z", "to": "2026-12-01T09:00:00Z", "reprocess": "failed",
                                     "max_active_runs": 2, "reverse": True, "conf": {"region": "eu"}})
        self.assertEqual(call.headers.get("authorization"), "Bearer t")

    def test_create_leaves_the_defaults_to_core(self):
        self.a.create_backfill("auto_1", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z")
        self.assertEqual(self.core.next_call().body, {"from": "2026-12-01T00:00:00Z", "to": "2026-12-01T00:00:00Z", "reverse": False})

    def test_list_get_pause_and_unpause(self):
        self.assertEqual([b["id"] for b in self.a.list_backfills("auto_1")], ["backfill_1"])
        self.assertEqual(self.a.get_backfill("backfill_1")["progress"]["running"], 2)
        self.assertEqual(self.a.pause_backfill("backfill_1")["state"], "paused")
        self.assertEqual(self.a.unpause_backfill("backfill_1")["state"], "running")

    def test_a_dry_run_sends_the_backfills_request_to_its_route(self):
        plan = self.a.dry_run_backfill("auto_1", "2026-12-01T00:00:00Z", "2026-12-01T09:00:00Z", reprocess="failed",
                                       reverse=True, conf={"region": "eu"})
        self.assertEqual((plan["total"], plan["skipped"]), (2, 1))
        self.assertEqual([s["action"] for s in plan["slots"]], ["create", "reprocess"])
        call = self.core.next_call()
        self.assertEqual((call.method, call.path), ("POST", "/apps/automation/api/automations/auto_1/backfills/dry_run"))
        self.assertEqual(call.body, {"from": "2026-12-01T00:00:00Z", "to": "2026-12-01T09:00:00Z", "reprocess": "failed",
                                     "reverse": True, "conf": {"region": "eu"}})

    def test_a_refused_dry_run_raises_cores_answer(self):
        with self.assertRaises(APIError) as cm:
            self.a.dry_run_backfill("auto_2", "2026-12-01T09:00:00Z", "2026-12-01T00:00:00Z")
        self.assertEqual(cm.exception.status_code, 400)

    def test_a_refused_cancel_raises_cores_answer(self):
        with self.assertRaises(APIError) as cm:
            self.a.cancel_backfill("backfill_1")
        self.assertEqual(cm.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
