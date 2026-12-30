"""AutomationClient's variable calls against a real local HTTP server standing
in for core's variable routes."""
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError
from tests.local_core import LocalCore

CITY = {"id": "var_1", "scope": "user", "name": "city", "value": "Lyon", "description": "where"}
BASE = {"id": "var_2", "scope": "cluster", "name": "base", "value": "https://example.org", "description": ""}


class VariablesTest(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "GET /apps/automation/api/variables": (200, {"variables": [CITY], "cluster": [BASE]}),
            "GET /apps/automation/api/variables/var_1": (200, CITY),
            "POST /apps/automation/api/variables": (201, CITY),
            "PUT /apps/automation/api/variables/var_1": (200, dict(CITY, value="Nice")),
            "DELETE /apps/automation/api/variables/var_1": (204, None),
            "POST /apps/automation/api/cluster-variables": (201, BASE),
            "PUT /apps/automation/api/cluster-variables/var_2": (200, BASE),
            "DELETE /apps/automation/api/cluster-variables/var_2": (403, {"error": "Access denied"}),
        })
        self.addCleanup(self.core.close)
        self.a = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_list_and_get(self):
        listed = self.a.list_variables()
        self.assertEqual(([v["name"] for v in listed["variables"]], [v["name"] for v in listed["cluster"]]), (["city"], ["base"]))
        self.assertEqual(self.a.get_variable("var_1")["value"], "Lyon")

    def test_set_update_and_delete_your_own(self):
        self.assertEqual(self.a.set_variable("city", "Lyon", description="where")["id"], "var_1")
        call = self.core.next_call()
        self.assertEqual((call.method, call.path, call.body), ("POST", "/apps/automation/api/variables",
                                                               {"name": "city", "value": "Lyon", "description": "where"}))
        self.assertEqual(self.a.update_variable("var_1", "city", "Nice")["value"], "Nice")
        call = self.core.next_call()
        self.assertEqual((call.method, call.path, call.body), ("PUT", "/apps/automation/api/variables/var_1",
                                                               {"name": "city", "value": "Nice", "description": ""}))
        self.a.delete_variable("var_1")
        self.assertEqual(self.core.next_call().path, "/apps/automation/api/variables/var_1")

    def test_the_clusters_go_to_their_own_routes(self):
        self.assertEqual(self.a.set_variable("base", "https://example.org", cluster=True)["scope"], "cluster")
        self.assertEqual(self.core.next_call().path, "/apps/automation/api/cluster-variables")
        self.a.update_variable("var_2", "base", "https://example.org", cluster=True)
        self.assertEqual(self.core.next_call().path, "/apps/automation/api/cluster-variables/var_2")
        with self.assertRaises(APIError) as cm:
            self.a.delete_variable("var_2", cluster=True)
        self.assertEqual(cm.exception.status_code, 403)


if __name__ == "__main__":
    unittest.main()
