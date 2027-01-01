"""Integration test for automation's backfills: a range run once each, one
at a time, its progress read through the other node, and a backfill
cancelled mid-way. Requires the integration cluster (make
integration-cluster-start).
"""
import time
import unittest
from datetime import datetime, timedelta, timezone

from localitas_client.client import APIError
from tests.test_automation_controls_integration import HeldEndpoint, await_sem, node


def hour_ago(n):
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return (now - timedelta(hours=n)).strftime("%Y-%m-%dT%H:%M:%SZ")


class TestAutomationBackfill(unittest.TestCase):
    def setUp(self):
        self.n1, self.n2 = node(1), node(2)

    def hourly(self, prefix, ep):
        name = f"{prefix}_{int(time.time() * 1000000)}"
        auto = self.n1._do("POST", "/apps/automation/api/automations", {
            "name": name, "description": "python sdk backfill test", "trigger_type": "periodic",
            "trigger_config": {"periodic": {"schedule": "0 * * * *", "timezone": "UTC"}}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "description": "", "nodes": [
                {"node_id": "work", "node_type": "http-api", "execution_strategy": "any_node",
                 "metadata": {"url": ep.url + "/work", "method": "POST", "max_retries": 0, "timeout_ms": 600000}},
            ]},
        })
        self.addCleanup(self.n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")
        return auto

    def backfill_runs(self, automation_id):
        return [r for r in self.n2.automation().list_runs(automation_id, limit=50) if r["triggered_by"] == "backfill"]

    def test_a_range_runs_once_each_and_a_cancel_ends_the_rest(self):
        ran = HeldEndpoint()
        self.addCleanup(ran.close)
        ran.release.set()
        auto = self.hourly("py_backfill", ran)
        b = self.n1.automation().create_backfill(auto["id"], hour_ago(3), hour_ago(1), max_active_runs=1, reverse=True)
        self.assertEqual((b["state"], b["progress"]["slots"], b["max_active_runs"], b["reverse"]), ("running", 3, 1, True))
        runs = self.backfill_runs(auto["id"])
        self.assertEqual(len(runs), 3)
        for r in runs:
            self.assertEqual(self.n2.automation().wait_for_run(r["id"], timeout=120)["status"], "completed")
        got = self.n2.automation().get_backfill(b["id"])
        self.assertEqual((got["progress"]["completed"], got["progress"]["made"]), (3, 3))
        self.assertEqual([x["id"] for x in self.n2.automation().list_backfills(auto["id"])], [b["id"]])

        held = HeldEndpoint()
        self.addCleanup(held.close)
        cancelled = self.hourly("py_backfill_cancel", held)
        cb = self.n1.automation().create_backfill(cancelled["id"], hour_ago(4), hour_ago(1), max_active_runs=1)
        await_sem(self, held.calls, "the first run's call")
        self.assertEqual(self.n2.automation().pause_backfill(cb["id"])["state"], "paused")
        self.assertEqual(self.n2.automation().unpause_backfill(cb["id"])["state"], "running")
        after = self.n2.automation().cancel_backfill(cb["id"])
        self.assertEqual((after["state"], after["progress"]["failed"]), ("cancelled", 3))
        held.release.set()
        ends = [self.n2.automation().wait_for_run(r["id"], timeout=120)["status"] for r in self.backfill_runs(cancelled["id"])]
        self.assertEqual(sorted(ends), ["completed", "failed", "failed", "failed"])

    def test_a_conf_is_checked_and_every_run_stores_it(self):
        ran = HeldEndpoint()
        self.addCleanup(ran.close)
        ran.release.set()
        name = f"py_backfill_conf_{int(time.time() * 1000000)}"
        auto = self.n1._do("POST", "/apps/automation/api/automations", {
            "name": name, "description": "python sdk backfill conf test", "trigger_type": "periodic",
            "trigger_config": {"periodic": {"schedule": "0 * * * *", "timezone": "UTC"}}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "description": "",
                           "params": {"city": {"type": "string", "default": "Paris"}, "days": {"type": "integer", "default": 7, "maximum": 30}},
                           "nodes": [
                               {"node_id": "work", "node_type": "http-api", "execution_strategy": "any_node",
                                "metadata": {"url": ran.url + "/work", "method": "POST", "max_retries": 0, "timeout_ms": 600000,
                                             "body": {"city": "{{params.city}}", "days": "{{params.days}}"}}},
                           ]},
        })
        self.addCleanup(self.n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")
        with self.assertRaises(APIError) as refused:
            self.n2.automation().create_backfill(auto["id"], hour_ago(2), hour_ago(1), conf={"days": 99})
        self.assertEqual(refused.exception.status_code, 400)
        self.assertIn("days", refused.exception.body)
        self.assertEqual(self.n1.automation().list_backfills(auto["id"]), [])

        b = self.n1.automation().create_backfill(auto["id"], hour_ago(2), hour_ago(1), conf={"city": "Lyon"})
        self.assertEqual(b["conf"], {"city": "Lyon"})
        runs = self.backfill_runs(auto["id"])
        self.assertEqual(len(runs), 2)
        for r in runs:
            done = self.n2.automation().wait_for_run(r["id"], timeout=120)
            self.assertEqual((done["status"], done["event_data"]), ("completed", {"city": "Lyon", "days": 7}))
        self.assertEqual(self.n2.automation().get_backfill(b["id"])["conf"], {"city": "Lyon"})


if __name__ == "__main__":
    unittest.main()
