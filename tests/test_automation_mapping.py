"""Mapped tasks (expand_over) and weight rules build the wire JSON core
reads, what core would refuse is refused when built, and a mark or a clear
of one instance sends its map_index, against a real local HTTP server
standing in for core."""
import unittest

from localitas_client import LocalitasClient
from localitas_client.automation import (
    AppCall, CreateAutomationRequest, DAGConfig, DAGNode, HTTPSettings, TriggerConfig, WEIGHT_RULE_ABSOLUTE,
    WEIGHT_RULE_UPSTREAM, http_node,
)
from tests.local_core import LocalCore


def call(node_id: str, path: str, **task) -> DAGNode:
    return http_node(node_id, "any_node", HTTPSettings(app=AppCall("ops", path)), **task)


def fan_out() -> CreateAutomationRequest:
    return CreateAutomationRequest(
        name="fan out", trigger_type="manual", trigger_config=TriggerConfig(), is_enabled=True,
        dag_config=DAGConfig("fan", "fan", nodes=[
            call("fetch", "/items"),
            call("process", "/items/{{map.item.id}}?i={{map.index}}", dependencies=["fetch"],
                 expand_over="{{fetch.response.items}}", priority_weight=3, weight_rule=WEIGHT_RULE_UPSTREAM),
            call("report", "/report", dependencies=["process"], weight_rule=WEIGHT_RULE_ABSOLUTE),
        ]),
    )


class MappingWireShape(unittest.TestCase):
    def test_expand_and_weight_rule_go_on_the_wire(self):
        nodes = {n["node_id"]: n for n in fan_out().to_dict()["dag_config"]["nodes"]}
        self.assertEqual(nodes["process"]["expand"], {"over": "{{fetch.response.items}}"})
        self.assertEqual(nodes["process"]["weight_rule"], "upstream")
        self.assertEqual(nodes["process"]["priority_weight"], 3)
        self.assertEqual(nodes["report"]["weight_rule"], "absolute")
        self.assertNotIn("expand", nodes["fetch"])
        self.assertNotIn("weight_rule", nodes["fetch"])


class MappingRefusals(unittest.TestCase):
    def test_what_core_would_refuse_is_refused_when_built(self):
        cases = {
            "over no template": dict(dependencies=["fetch"], expand_over="fetch.items"),
            "over not upstream": dict(dependencies=["fetch"], expand_over="{{other.items}}"),
            "weight rule": dict(weight_rule="heaviest"),
        }
        for name, task in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                call("process", "/x", **task)
        with self.assertRaises(ValueError):
            call("process", "/x/{{map.index}}")
        with self.assertRaises(ValueError):
            call("process", "/x/{{map.key}}", dependencies=["fetch"], expand_over="{{fetch.items}}")
        with self.assertRaises(ValueError):
            call("map", "/x")
        with self.assertRaises(ValueError):
            call("process", "/x", dependencies=["fetch"], expand_over="{{fetch.items}}", teardown_for=["fetch"])
        self.assertEqual(call("process", "/x/{{map.item}}", dependencies=["fetch"], expand_over="{{fetch.items}}").expand_over, "{{fetch.items}}")


class InstanceControls(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "POST /apps/automation/api/runs/run_1/tasks/process/state": (200, {"id": "run_1", "status": "running"}),
            "POST /apps/automation/api/runs/run_1/clear": (200, {"run": {"id": "run_1"}, "cleared": ["process[2]"]}),
        })
        self.addCleanup(self.core.close)
        self.auto = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_one_instance_or_all(self):
        self.auto.set_task_state("run_1", "process", "success", map_index=2)
        self.assertEqual(self.core.next_call().body["map_index"], 2)
        self.auto.set_task_state("run_1", "process", "failed")
        self.assertNotIn("map_index", self.core.next_call().body)
        cleared = self.auto.clear("run_1", tasks=["process"], map_index=2)
        self.assertEqual(cleared["cleared"], ["process[2]"])
        body = self.core.next_call().body
        self.assertEqual((body["tasks"], body["map_index"]), (["process"], 2))
        for bad in (-1, "2", True):
            with self.subTest(bad), self.assertRaises(ValueError):
                self.auto.clear("run_1", tasks=["process"], map_index=bad)


if __name__ == "__main__":
    unittest.main()
