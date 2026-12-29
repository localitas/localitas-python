"""AutomationClient's sharing calls against a real local HTTP server standing
in for core's sharing routes."""
import unittest

from localitas_client import SHARE_WRITE, LocalitasClient
from localitas_client.client import APIError
from tests.local_core import LocalCore

SHARES = {"automation_id": "auto_1", "owner_id": "alice",
          "shares": [{"user_id": "bob", "level": "read", "email": "bob@x", "name": "Bob", "created_by": "alice",
                      "created_at": "2026-12-26T10:00:00Z"}]}


class SharingTest(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "POST /apps/automation/api/automations/auto_1/shares": (201, SHARES),
            "POST /apps/automation/api/automations/auto_system/shares": (400, {"error": "cannot share: the cluster's own automations are not shared"}),
            "GET /apps/automation/api/automations/auto_1/shares": (200, SHARES),
            "DELETE /apps/automation/api/automations/auto_1/shares/bob%2Fx": (204, None),
            "GET /apps/automation/api/automations": (200, {"automations": [{"id": "auto_9", "owner_id": "carol", "access": "write"}], "count": 1}),
            "DELETE /apps/automation/api/automations/auto_1/shares/groups/fam%20ily": (204, None),
            "POST /apps/automation/api/automations/auto_1/transfer": (200, {"automation_id": "auto_1", "owner_id": "bob", "previous_owner_id": "alice"}),
            "POST /apps/automation/api/automations/auto_busy/transfer": (409, {"error": "cannot transfer now: a run of it is going"}),
        })
        self.addCleanup(self.core.close)
        self.a = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_share_sends_the_person_and_level(self):
        got = self.a.share("auto_1", "bob", SHARE_WRITE)
        self.assertEqual(got["owner_id"], "alice")
        call = self.core.next_call()
        self.assertEqual((call.method, call.path), ("POST", "/apps/automation/api/automations/auto_1/shares"))
        self.assertEqual(call.body, {"user_id": "bob", "level": "write"})

    def test_shares_unshare_and_shared_with_me(self):
        self.assertEqual(self.a.shares("auto_1")["shares"][0]["name"], "Bob")
        self.core.next_call()
        self.assertIsNone(self.a.unshare("auto_1", "bob/x"))
        self.assertEqual(self.core.next_call().path, "/apps/automation/api/automations/auto_1/shares/bob%2Fx")
        shared = self.a.list_shared()
        self.assertEqual([(s["id"], s["access"]) for s in shared], [("auto_9", "write")])
        self.assertEqual(self.core.next_call().query, "source=shared")

    def test_a_refusal_raises_cores_answer_and_a_bad_share_sends_nothing(self):
        with self.assertRaises(APIError) as cm:
            self.a.share("auto_system", "bob")
        self.assertEqual(cm.exception.status_code, 400)
        self.core.next_call()
        with self.assertRaises(ValueError):
            self.a.share("auto_1", "bob", "owner")
        with self.assertRaises(ValueError):
            self.a.share("auto_1", "")
        with self.assertRaises(Exception):
            self.core.next_call(timeout=0.2)

    def test_a_group_share_sends_the_group_and_unshares_by_its_route(self):
        self.a.share_group("auto_1", "family", SHARE_WRITE)
        call = self.core.next_call()
        self.assertEqual((call.method, call.path, call.body),
                         ("POST", "/apps/automation/api/automations/auto_1/shares", {"group_id": "family", "level": "write"}))
        self.assertIsNone(self.a.unshare_group("auto_1", "fam ily"))
        self.assertEqual(self.core.next_call().path, "/apps/automation/api/automations/auto_1/shares/groups/fam%20ily")
        with self.assertRaises(ValueError):
            self.a.share_group("auto_1", "")
        with self.assertRaises(ValueError):
            self.a.share_group("auto_1", "family", "owner")
        with self.assertRaises(Exception):
            self.core.next_call(timeout=0.2)

    def test_a_transfer_names_the_new_owner_and_raises_a_refusal(self):
        got = self.a.transfer("auto_1", "bob")
        self.assertEqual(got, {"automation_id": "auto_1", "owner_id": "bob", "previous_owner_id": "alice"})
        self.assertEqual(self.core.next_call().body, {"user_id": "bob"})
        with self.assertRaises(APIError) as cm:
            self.a.transfer("auto_busy", "bob")
        self.assertEqual(cm.exception.status_code, 409)
        self.core.next_call()
        with self.assertRaises(ValueError):
            self.a.transfer("auto_1", "")
        with self.assertRaises(Exception):
            self.core.next_call(timeout=0.2)


if __name__ == "__main__":
    unittest.main()
