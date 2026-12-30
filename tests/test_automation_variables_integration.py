"""Integration test for automation variables and the backfill dry run: a
variable set through one node is read by a run's task through the other,
the owner's over the cluster's; a dry run lists what a backfill would make
and makes nothing. Requires the integration cluster
(make integration-cluster-start).
"""
import json
import time
import unittest

from localitas_client import CreateAutomationRequest, DAGConfig, HTTPSettings, Param, TriggerConfig, http_node
from localitas_client.client import APIError

from tests.test_automation_backfill_integration import hour_ago
from tests.test_automation_controls_integration import node
from tests.test_automation_params_integration import BodyEndpoint


class TestAutomationVariables(unittest.TestCase):
    def test_a_task_reads_the_owners_variable_over_the_clusters(self):
        n1, n2 = node(1), node(2)
        name = f"py_city_{int(time.time() * 1000000)}"
        cluster = n1.automation().set_variable(name, "Paris", cluster=True)
        self.addCleanup(n1.automation().delete_variable, cluster["id"], True)
        mine = n1.automation().set_variable(name, "Lyon", description="where")
        self.assertEqual((mine["scope"], cluster["scope"]), ("user", "cluster"))
        listed = n2.automation().list_variables()
        self.assertIn((name, "Lyon"), [(v["name"], v["value"]) for v in listed["variables"]])
        self.assertIn((name, "Paris"), [(v["name"], v["value"]) for v in listed["cluster"]])
        with self.assertRaises(APIError) as taken:
            n2.automation().set_variable(name, "x")
        self.assertEqual(taken.exception.status_code, 409)
        with self.assertRaises(APIError) as secret:
            n1.automation().set_variable(name + "_password", "x")
        self.assertEqual(secret.exception.status_code, 400)

        ep = BodyEndpoint()
        self.addCleanup(ep.close)
        step = http_node("call", "any_node", HTTPSettings(
            url=ep.url + "/call", method="POST", max_retries=0, timeout_ms=30000,
            body={"city": "{{var.%s}}" % name, "days": "{{params.days}}"}))
        auto = n1.automation().create(CreateAutomationRequest(
            name, DAGConfig(name, name, [step], params={"days": Param("integer", default=7)}), "manual", TriggerConfig(), is_enabled=True))
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")

        def run_once(want):
            run = n2.automation().trigger(auto["id"])
            self.assertEqual(n1.automation().wait_for_run(run["id"], timeout=120)["status"], "completed")
            self.assertEqual(json.loads(ep.bodies[-1]), want)

        run_once({"city": "Lyon", "days": 7})
        n2.automation().update_variable(mine["id"], name, "Nice")
        run_once({"city": "Nice", "days": 7})
        n2.automation().delete_variable(mine["id"])
        run_once({"city": "Paris", "days": 7})

    def test_a_dry_run_makes_nothing(self):
        n1, n2 = node(1), node(2)
        ep = BodyEndpoint()
        self.addCleanup(ep.close)
        name = f"py_dry_run_{int(time.time() * 1000000)}"
        auto = n1._do("POST", "/apps/automation/api/automations", {
            "name": name, "description": "python sdk dry run test", "trigger_type": "periodic",
            "trigger_config": {"periodic": {"schedule": "0 * * * *", "timezone": "UTC"}}, "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "description": "", "nodes": [
                {"node_id": "work", "node_type": "http-api", "execution_strategy": "any_node",
                 "metadata": {"url": ep.url + "/work", "method": "POST", "max_retries": 0, "timeout_ms": 600000}},
            ]},
        })
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")
        plan = n2.automation().dry_run_backfill(auto["id"], hour_ago(3), hour_ago(1))
        self.assertEqual((plan["total"], plan["skipped"]), (3, 0))
        self.assertEqual([s["action"] for s in plan["slots"]], ["create"] * 3)
        self.assertEqual(n1.automation().list_backfills(auto["id"]), [])
        self.assertEqual([r for r in n1.automation().list_runs(auto["id"], limit=50) if r["triggered_by"] == "backfill"], [])
        with self.assertRaises(APIError) as refused:
            n1.automation().dry_run_backfill(auto["id"], hour_ago(1), hour_ago(3))
        self.assertEqual(refused.exception.status_code, 400)


if __name__ == "__main__":
    unittest.main()
