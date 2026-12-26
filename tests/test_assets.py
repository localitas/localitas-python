"""Assets through the SDK: each call is the request core's assets API takes
(its path, Idempotency-Key header and body), answered by a real local HTTP
server standing in for core; asset triggers are checked when built."""

import unittest

from localitas_client import AssetTrigger, LocalitasClient, TriggerConfig, all_of, any_of
from localitas_client.automation import CreateAutomationRequest, DAGConfig, HTTPSettings, http_node
from localitas_client.client import APIError
from tests.local_core import LocalCore

ASSETS = "/apps/automation/api/assets"


class AssetsClientTest(unittest.TestCase):
    def core(self, routes):
        core = LocalCore(routes)
        self.addCleanup(core.close)
        return core, LocalitasClient(core.url, "lt_app").automation()

    def test_create_list_get_delete(self):
        asset = {"id": "asset_1", "name": "orders", "kind": "data"}
        core, a = self.core({
            "POST " + ASSETS: (201, asset),
            "GET " + ASSETS: (200, {"assets": [asset]}),
            "GET " + ASSETS + "/asset_1": (200, dict(asset, producers=[], consumers=[{"id": "auto_1", "name": "c"}])),
            "DELETE " + ASSETS + "/asset_1": (204, None),
        })
        self.assertEqual(a.create_asset("orders", uri="s3://b/orders"), asset)
        self.assertEqual(core.next_call().body, {"name": "orders", "uri": "s3://b/orders"})
        a.create_asset("inbox", kind="folder", ref_id="dir_1")
        self.assertEqual(core.next_call().body, {"name": "inbox", "kind": "folder", "ref_id": "dir_1"})
        self.assertEqual(a.list_assets(), [asset])
        core.next_call()
        self.assertEqual(a.get_asset("asset_1")["consumers"][0]["id"], "auto_1")
        core.next_call()
        a.delete_asset("asset_1")
        self.assertEqual(core.next_call().method, "DELETE")

    def test_emit_sends_its_key_and_data(self):
        core, a = self.core({"POST " + ASSETS + "/asset_1/events": (201, {"id": 7, "asset_id": "asset_1"})})
        self.assertEqual(a.emit_asset_event("asset_1", {"rows": 3}, idempotency_key="load-1")["id"], 7)
        call = core.next_call()
        self.assertEqual(call.headers["idempotency-key"], "load-1")
        self.assertEqual(call.body, {"data": {"rows": 3}})
        a.emit_asset_event("asset_1")
        call = core.next_call()
        self.assertNotIn("idempotency-key", call.headers)
        self.assertEqual(call.body, {})

    def test_a_reused_key_raises_core_409(self):
        core, a = self.core({"POST " + ASSETS + "/asset_1/events": (409, {"error": "the Idempotency-Key was used"})})
        with self.assertRaises(APIError) as caught:
            a.emit_asset_event("asset_1", {"rows": 4}, idempotency_key="load-1")
        self.assertEqual(caught.exception.status_code, 409)

    def test_events_page(self):
        core, a = self.core({"GET " + ASSETS + "/asset_1/events": (200, {"events": [{"id": 3}, {"id": 2}]})})
        self.assertEqual([e["id"] for e in a.list_asset_events("asset_1", before=4, limit=2)], [3, 2])
        self.assertEqual(sorted(core.next_call().query.split("&")), ["before=4", "limit=2"])


class AssetTriggerTest(unittest.TestCase):
    def test_conditions_build_core_json(self):
        cfg = TriggerConfig(asset=AssetTrigger(any=[all_of("a", "b"), any_of("c")], batch=True))
        self.assertEqual(cfg.to_dict(), {"asset": {"any": [{"all": ["a", "b"]}, {"any": ["c"]}], "batch": True}})
        req = CreateAutomationRequest(
            name="on-orders", trigger_type="asset", trigger_config=TriggerConfig(asset=AssetTrigger(all=["a"])),
            dag_config=DAGConfig("on-orders", "on-orders", nodes=[
                http_node("load", "any_node", HTTPSettings(url="http://10.0.0.5/load", method="POST"), outlets=["b"]),
            ]))
        body = req.to_dict()
        self.assertEqual(body["trigger_config"], {"asset": {"all": ["a"]}})
        self.assertEqual(body["dag_config"]["nodes"][0]["outlets"], ["b"])

    def test_bad_conditions_are_refused(self):
        for bad in (dict(), dict(all=["a"], any=["b"]), dict(any=[""]), dict(any=[{"some": ["a"]}]),
                    dict(any=[{"all": []}]), dict(any=[7])):
            with self.assertRaises(ValueError, msg=repr(bad)):
                AssetTrigger(**bad)
        with self.assertRaises(TypeError):
            AssetTrigger(any=["a"], batch="yes")
        with self.assertRaises(ValueError):
            http_node("load", "any_node", HTTPSettings(url="http://10.0.0.5/load"), outlets=[""])


if __name__ == "__main__":
    unittest.main()
