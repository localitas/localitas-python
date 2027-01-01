"""A value set through one node of the integration cluster is awaited on
the other, which answers once it runs it, compared as it runs it; a value
no one sets raises TimeoutError after the timeout; an undeclared key and a
value the key refuses raise core's APIError at once. Requires the
integration cluster (run through core's make test-localitas-python)."""
import os
import time
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
KEY = "core.supervise.not_ready_alarm"


def node_url(n):
    return os.environ[f"INTEG_NODE{n}_URL"]


class TestAwaitClusterSetting(unittest.TestCase):
    def setUp(self):
        self.node1 = LocalitasClient(node_url(1)).with_token(INTEG_TOKEN)
        self.node2 = LocalitasClient(node_url(2)).with_token(INTEG_TOKEN)
        self.before = self.node2.cluster_setting(KEY)["running"]
        self.assertNotEqual(self.before, "53m0s", f"node 2 already runs {KEY} 53m")
        self.addCleanup(self._reset)

    def _reset(self):
        self.node1.reset_cluster_setting(KEY)
        for node in (self.node1, self.node2):
            node.await_cluster_setting(KEY, self.before, timeout=60)

    def test_awaited_through_the_other_node_once_it_runs_the_value(self):
        start = time.monotonic()
        with self.assertRaises(TimeoutError):
            self.node2.await_cluster_setting(KEY, "53m", timeout=0.7)
        self.assertGreaterEqual(time.monotonic() - start, 0.6)

        self.node1.set_cluster_setting(KEY, "53m")
        got = self.node2.await_cluster_setting(KEY, "53m", timeout=60)
        self.assertTrue(got["reached"])
        self.assertTrue(got["set"])
        self.assertEqual(got["running"], "53m0s")

    def test_refuses_an_undeclared_key_and_a_refused_value_at_once(self):
        for key, value, status in (("core.nope", 1, 404), (KEY, "10ms", 400), (KEY, 17, 400)):
            start = time.monotonic()
            with self.assertRaises(APIError) as caught:
                self.node2.await_cluster_setting(key, value, timeout=60)
            self.assertEqual(caught.exception.status_code, status, f"{key} {value}")
            self.assertLess(time.monotonic() - start, 5, f"{key} {value}")


if __name__ == "__main__":
    unittest.main()
