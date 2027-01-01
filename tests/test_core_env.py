"""A process finds core through its environment alone: core sets CORE_URL
and LOCALITAS_API_TOKEN for every app it starts, and `localitas run` for any
other process. No file of the node's home is read, as in the Go and Node
SDKs."""

import os
import tempfile
import unittest
from pathlib import Path

from localitas_client import ConfigError, LocalitasClient, default_token, dbapi
from tests.local_core import LocalCore
from tests.test_default_client import env


class TestEnvironmentOnly(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({"GET /apps/data/api/databases": (200, [{"id": "db1"}])})
        self.addCleanup(self.core.close)
        self.home = tempfile.mkdtemp()

    def test_default_reaches_the_core_its_environment_names(self):
        with env(CORE_URL=self.core.url, LOCALITAS_API_TOKEN="lt_container"):
            client = LocalitasClient.default()
            self.assertEqual(default_token(), "lt_container")
        self.assertEqual(client.list_databases(), [{"id": "db1"}])
        self.assertEqual(self.core.next_call().headers["authorization"], "Bearer lt_container")

    def test_no_file_of_the_home_is_read(self):
        (Path(self.home) / "core.env").write_text(f"CORE_URL={self.core.url}\nLOCALITAS_API_TOKEN=lt_node\n")
        (Path(self.home) / "config.yaml").write_text("core:\n  auth:\n    api_token: lt_node\n")
        with env(CORE_URL=None, LOCALITAS_API_TOKEN=None, LOCALITAS_HOME=self.home, HOME=self.home):
            with self.assertRaises(ConfigError) as caught:
                LocalitasClient.default()
            self.assertEqual(default_token(), "")
            with self.assertRaisesRegex(ConfigError, "CORE_URL is not set"):
                dbapi.connect("db1", token="lt_x")
        for want in ("CORE_URL", "localitas run"):
            self.assertIn(want, str(caught.exception))

    def test_a_url_without_a_token_names_the_variable(self):
        with env(CORE_URL=self.core.url, LOCALITAS_API_TOKEN=None):
            with self.assertRaisesRegex(ConfigError, "LOCALITAS_API_TOKEN is not set.*localitas run"):
                LocalitasClient.default()

    def test_a_bad_url_is_refused_naming_it(self):
        with env(CORE_URL="localhost:1", LOCALITAS_API_TOKEN="lt_node"):
            with self.assertRaisesRegex(ConfigError, "'localhost:1' \\(from the environment\\)"):
                LocalitasClient.default()


if __name__ == "__main__":
    unittest.main()
