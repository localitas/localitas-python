"""Branching, task groups, setup/teardown and the new trigger rules build
the wire JSON core reads, and what core would refuse is refused when built."""

import json
import unittest

from localitas_client import (
    Branch, BranchCase, BranchCondition, COMPLETION_SKIPPED, Group, branch_node,
)
from localitas_client.automation import (
    AppCall, CreateAutomationRequest, DAGConfig, DAGNode, HTTPSettings, TRIGGER_RULES, TriggerConfig, http_node,
)


def call(node_id: str, path: str, **task) -> DAGNode:
    return http_node(node_id, "any_node", HTTPSettings(app=AppCall("ops", path)), **task)


def deploy() -> CreateAutomationRequest:
    return CreateAutomationRequest(
        name="deploy", trigger_type="manual", trigger_config=TriggerConfig(), is_enabled=True,
        dag_config=DAGConfig("deploy", "deploy", groups=[Group("etl", tooltip="the pipeline")], nodes=[
            call("create", "/cluster"),
            call("fetch", "/status", dependencies=["create"], group="etl.extract"),
            branch_node("pick", "any_node", Branch(
                cases=[BranchCase(BranchCondition("{{fetch.response.env}}", "==", "prod"), ["deploy"]),
                       BranchCase(BranchCondition("{{fetch.response.n}}", "in", [1, 2]), [])],
                default=["skip"]), dependencies=["fetch"]),
            call("deploy", "/deploy", dependencies=["pick"]),
            call("skip", "/skip", dependencies=["pick"]),
            call("join", "/join", dependencies=["deploy", "skip"], trigger_rule="none_failed_min_one_success"),
            call("delete", "/cluster", dependencies=["join"], teardown_for=["create"], on_failure_fail_run=True),
        ]),
    )


class AuthoringWireShape(unittest.TestCase):
    def test_the_authoring_fields_go_on_the_wire(self):
        dag = deploy().to_dict()["dag_config"]
        nodes = {n["node_id"]: n for n in dag["nodes"]}
        self.assertEqual(dag["groups"], [{"group_id": "etl", "tooltip": "the pipeline"}])
        self.assertEqual(nodes["fetch"]["group"], "etl.extract")
        self.assertEqual(nodes["delete"]["teardown_for"], ["create"])
        self.assertIs(nodes["delete"]["on_failure_fail_run"], True)
        self.assertEqual(nodes["join"]["trigger_rule"], "none_failed_min_one_success")
        self.assertEqual(nodes["pick"]["node_type"], "branch")
        self.assertEqual(nodes["pick"]["metadata"], {
            "cases": [
                {"when": {"value": "{{fetch.response.env}}", "op": "==", "literal": "prod"}, "follow": ["deploy"]},
                {"when": {"value": "{{fetch.response.n}}", "op": "in", "literal": [1, 2]}, "follow": []},
            ],
            "default": ["skip"],
        })
        for unset in ("group", "teardown_for", "on_failure_fail_run"):
            self.assertNotIn(unset, nodes["create"])
        self.assertNotIn("groups", DAGConfig("x", "x", nodes=[call("a", "/a")]).to_dict())
        json.dumps(deploy().to_dict())

    def test_every_airflow_rule_is_taken(self):
        self.assertEqual(set(TRIGGER_RULES), {
            "all_success", "all_failed", "all_done", "all_skipped", "one_success", "one_failed", "none_failed",
            "none_failed_min_one_success", "none_skipped", "always"})
        for rule in TRIGGER_RULES:
            call("t", "/t", trigger_rule=rule)
        self.assertEqual(COMPLETION_SKIPPED, "skipped")


class AuthoringRefusals(unittest.TestCase):
    def test_what_core_would_refuse_is_refused_when_built(self):
        cases = {
            "rule": lambda: call("t", "/t", trigger_rule="one_done_maybe"),
            "group": lambda: call("t", "/t", group="etl..x"),
            "fail run off a teardown": lambda: call("t", "/t", on_failure_fail_run=True),
            "teardown rule": lambda: call("t", "/t", teardown_for=["s"], trigger_rule="all_done"),
            "teardown of itself": lambda: call("t", "/t", teardown_for=["t"]),
            "teardown not a list": lambda: call("t", "/t", teardown_for="s"),
            "no template": lambda: BranchCondition("prod", "==", "prod"),
            "op": lambda: BranchCondition("{{a.b}}", "~", "x"),
            "lt string": lambda: BranchCondition("{{a.b}}", "<", "10"),
            "lt bool": lambda: BranchCondition("{{a.b}}", ">", True),
            "in empty": lambda: BranchCondition("{{a.b}}", "in", []),
            "in object": lambda: BranchCondition("{{a.b}}", "in", [{"x": 1}]),
            "exists literal": lambda: BranchCondition("{{a.b}}", "exists", "x"),
            "eq list": lambda: BranchCondition("{{a.b}}", "==", [1]),
            "eq none": lambda: BranchCondition("{{a.b}}", "=="),
            "no cases": lambda: Branch([]),
            "follow not a list": lambda: BranchCase(BranchCondition("{{a.b}}", "exists"), "x"),
            "branch type": lambda: branch_node("b", "any_node", {"cases": []}),
            "group id": lambda: Group("g h"),
        }
        for name, build in cases.items():
            with self.subTest(name):
                with self.assertRaises((ValueError, TypeError)):
                    build()


if __name__ == "__main__":
    unittest.main()
