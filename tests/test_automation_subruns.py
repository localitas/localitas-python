"""run_automation tasks, deadlines and callbacks build the wire JSON core
reads, and what core would refuse is refused when built."""

import json
import unittest

from localitas_client import Callback, Deadline, RunAutomation, run_automation_node
from localitas_client.automation import (
    AppCall, CreateAutomationRequest, DAGConfig, HTTPSettings, TriggerConfig, http_node,
)


def parent() -> CreateAutomationRequest:
    return CreateAutomationRequest(
        name="parent", trigger_type="manual", is_enabled=True,
        trigger_config=TriggerConfig(
            deadlines=[Deadline("queued_at", "30m", notify="flash"), Deadline("started_at", "2h", automation_id="auto_alert")],
            on_failure=Callback("auto_alert"), on_retry=Callback("auto_alert", tasks=["prep"])),
        dag_config=DAGConfig("parent", "parent", nodes=[
            http_node("prep", "any_node", HTTPSettings(app=AppCall("weather", "/api/prep"))),
            run_automation_node("kid", "any_node", RunAutomation(
                "auto_child", conf={"city": "{{prep.response.city}}"}, wait=True, allowed_states=["completed"],
                on_parent_end="abandon", timeout="2h"), dependencies=["prep"]),
        ]),
    )


class TestRunAutomation(unittest.TestCase):
    def test_the_request_is_what_core_reads(self):
        body = json.loads(json.dumps(parent().to_dict()))
        kid = body["dag_config"]["nodes"][1]
        self.assertEqual(kid["node_type"], "run_automation")
        self.assertEqual(kid["dependencies"], ["prep"])
        self.assertEqual(kid["metadata"], {"automation_id": "auto_child", "conf": {"city": "{{prep.response.city}}"},
                                           "wait": True, "allowed_states": ["completed"], "on_parent_end": "abandon",
                                           "timeout": "2h"})
        trigger = body["trigger_config"]
        self.assertEqual(trigger["deadlines"], [{"reference": "queued_at", "interval": "30m", "notify": "flash"},
                                                {"reference": "started_at", "interval": "2h", "automation_id": "auto_alert"}])
        self.assertEqual(trigger["on_failure"], {"automation_id": "auto_alert"})
        self.assertEqual(trigger["on_retry"], {"automation_id": "auto_alert", "tasks": ["prep"]})
        self.assertNotIn("on_success", trigger)

    def test_a_task_that_does_not_wait_sends_no_wait(self):
        node = run_automation_node("kid", "any_node", RunAutomation("auto_child"))
        self.assertEqual(node.to_dict()["metadata"], {"automation_id": "auto_child"})

    def test_what_core_refuses_is_refused(self):
        for name, build in {
            "no automation": lambda: RunAutomation(""),
            "conf a list": lambda: RunAutomation("a", conf=[1]),
            "states without wait": lambda: RunAutomation("a", failed_states=["failed"]),
            "unknown state": lambda: RunAutomation("a", wait=True, allowed_states=["success"]),
            "state twice": lambda: RunAutomation("a", wait=True, allowed_states=["failed", "failed"]),
            "in both": lambda: RunAutomation("a", wait=True, allowed_states=["failed"], failed_states=["failed"]),
            "policy": lambda: RunAutomation("a", wait=True, on_parent_end="request_cancel"),
            "timeout": lambda: RunAutomation("a", wait=True, timeout="soon"),
            "reference": lambda: Deadline("fixed", "5m", notify="flash"),
            "interval": lambda: Deadline("queued_at", "soon", notify="flash"),
            "notify": lambda: Deadline("queued_at", "5m", notify="loud"),
            "does nothing": lambda: Deadline("queued_at", "5m"),
            "deadline twice": lambda: TriggerConfig(deadlines=[Deadline("queued_at", "5m", notify="flash")] * 2),
            "callback target": lambda: Callback(""),
            "callback task twice": lambda: Callback("a", tasks=["x", "x"]),
            "not a callback": lambda: TriggerConfig(on_failure={"automation_id": "a"}),
            "not a run": lambda: run_automation_node("kid", "any_node", {"automation_id": "a"}),
        }.items():
            with self.subTest(name), self.assertRaises((ValueError, TypeError)):
                build()


if __name__ == "__main__":
    unittest.main()
