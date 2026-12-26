"""AutomationClient's versions, diff, export and import, and clear's
run_on_latest, against a real local HTTP server standing in for core."""
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError
from tests.local_core import LocalCore

BASE = "/apps/automation/api/automations/auto_1"
DOC = "name: Nightly\ntrigger_type: manual\ndag_config:\n  nodes:\n    - node_id: fetch\n      node_type: http-api\n"


class AutomationVersionsTest(unittest.TestCase):
    def setUp(self):
        listing = {"count": 2, "current": 2, "versions": [
            {"id": "ver_2", "automation_id": "auto_1", "version": 2, "created_by": "user_a", "created_at": "2026-12-26T10:00:00Z", "runs": 3},
            {"id": "ver_1", "automation_id": "auto_1", "version": 1, "created_by": "user_a", "created_at": "2026-12-26T09:00:00Z", "runs": 0}]}
        diff = {"from": 1, "to": 2, "nodes_added": ["store"], "nodes_removed": [], "same": False,
                "nodes_changed": [{"node_id": "fetch", "fields": [{"path": "metadata.url", "before": '"/a"', "after": '"/b"', "execution": True}]}],
                "trigger": [], "dag": []}
        self.core = LocalCore({
            f"GET {BASE}/versions": (200, listing),
            f"GET {BASE}/versions/1": (200, {"id": "ver_1", "version": 1, "dag_config": {"nodes": []}, "trigger_config": {}}),
            f"GET {BASE}/versions/1/diff/2": (200, diff),
            f"GET {BASE}/export": (200, DOC.encode()),
            f"GET /apps/automation/api/automations/missing/export": (404, {"error": "Automation not found"}),
            "POST /apps/automation/api/automations/import": (201, {"id": "auto_1", "name": "Nightly", "version": 1, "version_id": "ver_1"}),
            "POST /apps/automation/api/runs/run_1/clear": (200, {"run": {"id": "run_1", "version": 2}, "cleared": ["fetch"]}),
        })
        self.addCleanup(self.core.close)
        self.auto = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_versions_version_and_diff(self):
        listing = self.auto.versions("auto_1")
        self.assertEqual(listing["current"], 2)
        self.assertEqual([v["version"] for v in listing["versions"]], [2, 1])
        self.assertEqual(self.auto.version("auto_1", 1)["dag_config"], {"nodes": []})
        diff = self.auto.diff_versions("auto_1", 1, 2)
        self.assertEqual(diff["nodes_added"], ["store"])
        self.assertEqual(diff["nodes_changed"][0]["fields"][0]["after"], '"/b"')
        paths = [self.core.next_call().path for _ in range(3)]
        self.assertEqual(paths, [f"{BASE}/versions", f"{BASE}/versions/1", f"{BASE}/versions/1/diff/2"])

    def test_export_returns_the_yaml_and_import_sends_it(self):
        self.assertEqual(self.auto.export("auto_1"), DOC)
        self.assertEqual(self.core.next_call().query, "")
        self.assertEqual(self.auto.export("auto_1", version=2), DOC)
        self.assertEqual(self.core.next_call().query, "version=2")
        auto = self.auto.import_(DOC)
        self.assertEqual((auto["id"], auto["version"]), ("auto_1", 1))
        call = self.core.next_call()
        self.assertEqual(call.headers["content-type"], "application/yaml")
        self.assertEqual(call.body, DOC)

    def test_a_refused_export_raises_cores_answer(self):
        with self.assertRaises(APIError) as caught:
            self.auto.export("missing")
        self.assertEqual(caught.exception.status_code, 404)

    def test_clear_on_the_latest_version(self):
        self.auto.clear("run_1", tasks=["fetch"], run_on_latest=True)
        body = self.core.next_call().body
        self.assertTrue(body["run_on_latest"])
        self.assertEqual(body["tasks"], ["fetch"])
        self.auto.clear("run_1")
        self.assertFalse(self.core.next_call().body["run_on_latest"])


if __name__ == "__main__":
    unittest.main()
