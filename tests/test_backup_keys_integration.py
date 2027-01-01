"""The cluster's backup keys through the Python SDK on the integration
cluster: an admin issues the emergency kit through one node (replacing the
one a run before issued, as a lost kit is replaced); a second kit that names
none is refused through the other, without the key; the key is in no list.
A passphrase slot is added and removed; a short one is refused; a user who
is not an admin reaches none of it. Requires the integration cluster (run
through core's make test-localitas-python)."""
import os
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"


def node_url(n):
    return os.environ[f"INTEG_NODE{n}_URL"]


class TestBackupKeys(unittest.TestCase):
    def setUp(self):
        self.admin1 = LocalitasClient(node_url(1)).with_token(INTEG_TOKEN)
        self.admin2 = LocalitasClient(node_url(2)).with_token(INTEG_TOKEN)
        self.bob = LocalitasClient(node_url(1)).with_token(BOB_TOKEN)

    def test_the_kit_is_shown_once_and_slots_come_and_go(self):
        before = self.admin1.backup_keys()
        replaces = next((s["id"] for s in before["slots"] if s["kind"] == "recovery"), "")
        issued = self.admin1.issue_backup_kit(replaces)
        key = issued["kit"]["recovery_key"]
        self.assertEqual(key.count("-"), 10)
        self.assertEqual(issued["kit"]["slot"]["kind"], "recovery")

        with self.assertRaises(APIError) as refused:
            self.admin2.issue_backup_kit()
        self.assertEqual(refused.exception.status_code, 409)
        self.assertNotIn(key, str(refused.exception))

        after = self.admin2.backup_keys()
        self.assertTrue(after["kit_issued"])
        ids = [s["id"] for s in after["slots"]]
        self.assertIn(issued["kit"]["slot"]["id"], ids)
        if replaces:
            self.assertNotIn(replaces, ids)
        self.assertNotIn(key, str(after))

        added = self.admin2.add_backup_passphrase("a passphrase for the Python SDK")
        self.assertEqual(added["slot"]["kind"], "passphrase")
        with self.assertRaises(APIError) as short:
            self.admin1.add_backup_passphrase("too short")
        self.assertEqual(short.exception.status_code, 400)
        self.admin1.remove_backup_key(added["slot"]["id"])
        with self.assertRaises(APIError) as gone:
            self.admin1.remove_backup_key(added["slot"]["id"])
        self.assertEqual(gone.exception.status_code, 404)

        for call in (self.bob.backup_keys, lambda: self.bob.issue_backup_kit(issued["kit"]["slot"]["id"])):
            with self.assertRaises(APIError) as forbidden:
                call()
            self.assertEqual(forbidden.exception.status_code, 403)


if __name__ == "__main__":
    unittest.main()
