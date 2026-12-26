"""Unit tests for the approval node builder: what core refuses is refused
when built, and to_dict is the metadata core decodes."""
import unittest

from localitas_client import Approval, ApprovalOption, Param, approval_node


class TestApproval(unittest.TestCase):
    def test_to_dict_is_cores_metadata(self):
        node = approval_node("approve", "any_node", Approval(
            subject="Ship {{build.response.version}}?", body="Asked by {{run.id}}.",
            options=["Ship", ApprovalOption("Hold", follow=["wait"])],
            params={"reason": Param("string", default="no answer")},
            assigned_users=["u-bob"], response_timeout="24h", defaults=["Hold"]), dependencies=["build"])
        self.assertEqual(node.to_dict(), {
            "node_id": "approve", "node_type": "approval", "execution_strategy": "any_node", "dependencies": ["build"],
            "metadata": {
                "subject": "Ship {{build.response.version}}?", "body": "Asked by {{run.id}}.",
                "options": [{"label": "Ship", "follow": None}, {"label": "Hold", "follow": ["wait"]}],
                "params": {"reason": {"type": "string", "default": "no answer"}},
                "assigned_users": ["u-bob"], "response_timeout": "24h", "defaults": ["Hold"],
            },
        })

    def test_what_core_refuses_is_refused(self):
        two = ["Ship", "Hold"]
        cases = {
            "no subject": dict(subject="", options=two),
            "no options": dict(subject="Go?", options=[]),
            "a label twice": dict(subject="Go?", options=["A", "A"]),
            "a default not an option": dict(subject="Go?", options=two, defaults=["Maybe"]),
            "two defaults, single": dict(subject="Go?", options=two, defaults=["Ship", "Hold"]),
            "a user twice": dict(subject="Go?", options=two, assigned_users=["u", "u"]),
            "a timeout no duration": dict(subject="Go?", options=two, response_timeout="soon"),
            "defaults, a required param": dict(subject="Go?", options=two, defaults=["Hold"], params={"why": Param("string", required=True)}),
        }
        for name, kwargs in cases.items():
            with self.subTest(name), self.assertRaises((ValueError, TypeError)):
                Approval(**kwargs)
        with self.assertRaises(TypeError):
            approval_node("approve", "any_node", {"subject": "Go?"})
        with self.assertRaises(ValueError):
            ApprovalOption("Ship", follow=[""])
        multi = Approval(subject="Which?", options=two, multiple=True, defaults=["Ship", "Hold"])
        self.assertTrue(multi.to_dict()["multiple"])


if __name__ == "__main__":
    unittest.main()
