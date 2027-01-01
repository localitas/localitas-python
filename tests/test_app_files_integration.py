"""An app's own area of the managed files through both nodes of the
integration cluster. Requires the integration cluster; core's make
test-localitas-python names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL)."""

import os
import time
import unittest

from localitas_client import APIError, LocalitasClient, NoAppIDError
from localitas_client.scope import APP_ID_VAR

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration nodes' own token (core.auth.api_token in core's
# config-integration.yaml): core's own calls, which name the app whose area
# they act in, as an app run on the node with localitas run does.
SYSTEM_TOKEN = "lt_integsys_529a41042a5a57a7e0c8f39734077565a4c58aa9943766210ebbc20cc11fe8a6"


class TestAppFilesIntegration(unittest.TestCase):
    def setUp(self):
        before = os.environ.get(APP_ID_VAR)
        self.addCleanup(lambda: os.environ.__setitem__(APP_ID_VAR, before) if before is not None
                        else os.environ.pop(APP_ID_VAR, None))

    def test_stores_reads_and_removes_in_the_apps_own_area(self):
        app_id = f"app_sdkpy{time.time_ns():023d}"
        os.environ[APP_ID_VAR] = app_id
        writer = LocalitasClient(NODE1_URL).with_token(SYSTEM_TOKEN).app_files()
        reader = LocalitasClient(NODE2_URL).with_token(SYSTEM_TOKEN).app_files()
        body = b"PMTiles\x03 the bytes of a region"

        node = writer.create("Maps", "region.pmtiles", body)
        self.assertEqual(node["owner_id"], f"app:{app_id}")
        self.assertEqual(node["path"], "Maps/region.pmtiles")
        self.assertEqual(node["size"], len(body))
        again = writer.create("Maps", "region.pmtiles", body)
        self.assertEqual(again["name"], "region (2).pmtiles")

        self.assertEqual(reader.read_range(node["id"], 3, 5), body[3:8])
        with self.assertRaises(ValueError):
            reader.read_range(node["id"], 0, 0)
        self.assertEqual(reader.stat(node["id"])["id"], node["id"])

        for n in (node, again):
            writer.remove(n["id"])
        with self.assertRaises(APIError) as gone:
            reader.stat(node["id"])
        self.assertEqual(gone.exception.status_code, 404)
        with self.assertRaises(APIError) as gone:
            reader.read_range(node["id"], 0, 4)
        self.assertEqual(gone.exception.status_code, 404)

    def test_an_app_with_no_id_has_no_area(self):
        os.environ[APP_ID_VAR] = ""
        files = LocalitasClient("http://localhost:1").with_token(SYSTEM_TOKEN).app_files()
        for call in (lambda: files.create("Maps", "a.bin", b"x"), lambda: files.stat("x"),
                     lambda: files.remove("x"), lambda: files.read_range("x", 0, 1)):
            with self.assertRaises(NoAppIDError):
                call()


if __name__ == "__main__":
    unittest.main()
