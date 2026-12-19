"""An admin lists the cluster settings, sets one with the value of its type,
reads it back and resets it, each at the key's own path."""

import unittest

from localitas_client import LocalitasClient
from tests.local_core import LocalCore

MODELS = [{"id": "mlx-community/a", "role": "text"}]
UNSET = {"key": "core.llm.models", "description": "The LLM models", "set": False, "running": []}
SET = dict(UNSET, set=True, value=MODELS, updated_by="user-1")


class TestClusterSettings(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "GET /api/cluster/settings": (200, {"settings": [UNSET]}),
            "PUT /api/cluster/settings/core.llm.models": (200, SET),
            "GET /api/cluster/settings/core.llm.models": (200, SET),
            "DELETE /api/cluster/settings/core.llm.models": (200, UNSET),
        })
        self.addCleanup(self.core.close)
        self.client = LocalitasClient(self.core.url, "lt_admin")

    def test_lists_sets_reads_and_resets(self):
        self.assertEqual(self.client.cluster_settings()[0]["key"], "core.llm.models")
        self.assertTrue(self.client.set_cluster_setting("core.llm.models", MODELS)["set"])
        self.assertEqual(self.client.cluster_setting("core.llm.models")["value"], MODELS)
        self.assertFalse(self.client.reset_cluster_setting("core.llm.models")["set"])
        calls = [self.core.next_call() for _ in range(4)]
        self.assertEqual([f"{c.method} {c.path}" for c in calls], [
            "GET /api/cluster/settings",
            "PUT /api/cluster/settings/core.llm.models",
            "GET /api/cluster/settings/core.llm.models",
            "DELETE /api/cluster/settings/core.llm.models",
        ])
        self.assertEqual(calls[1].body, {"value": MODELS})


if __name__ == "__main__":
    unittest.main()
