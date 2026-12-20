"""create_notification says whose inbox a notification is for: nobody named
(the caller's own), one person, or the admins."""

import unittest

from localitas_client import LocalitasClient
from tests.local_core import LocalCore


class TestCreateNotification(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({"POST /api/notifications": (201, {"status": "created"})})
        self.addCleanup(self.core.close)
        self.client = LocalitasClient(self.core.url, "lt_token")

    def test_names_nobody_for_the_callers_own_inbox(self):
        self.client.create_notification("backup finished", message="3 files", app="backup", level="success")
        self.assertEqual(self.core.next_call().body, {
            "app": "backup", "level": "success", "title": "backup finished", "message": "3 files",
        })

    def test_names_a_person(self):
        self.client.create_notification("export failed", to_user_id="u-alice")
        self.assertEqual(self.core.next_call().body["to"], {"user_id": "u-alice"})

    def test_names_the_admins(self):
        self.client.create_notification("backup failed", to_admins=True)
        self.assertEqual(self.core.next_call().body["to"], {"admins": True})

    def test_asks_core_to_push_it(self):
        self.client.create_notification("backup failed", to_admins=True, delivery="push")
        self.assertEqual(self.core.next_call().body["delivery"], "push")


if __name__ == "__main__":
    unittest.main()
