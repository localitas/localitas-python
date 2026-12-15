"""An admin lists what the apps ask for in their roles.json and approves one,
by the app's name and the request's."""

import unittest

from localitas_client import LocalitasClient
from tests.local_core import LocalCore

LISTED = {"requests": [{"app": "money", "request": "sync", "status": "pending",
                        "role": {"name": "money-sync", "level": "write", "apps": ["money"]}}], "problems": []}
APPROVED = {"name": "money-sync", "level": "write", "apps": ["money"]}


class TestRoleRequests(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "GET /api/app-roles": (200, LISTED),
            "POST /api/app-roles/money/sync/approve": (200, APPROVED),
        })
        self.addCleanup(self.core.close)
        self.client = LocalitasClient(self.core.url, "lt_admin")

    def test_lists_and_approves(self):
        listed = self.client.list_role_requests()
        self.assertEqual(listed["requests"][0]["status"], "pending")
        self.assertEqual(self.client.approve_role_request("money", "sync")["name"], "money-sync")
        calls = [self.core.next_call(), self.core.next_call()]
        self.assertEqual([f"{c.method} {c.path}" for c in calls],
                         ["GET /api/app-roles", "POST /api/app-roles/money/sync/approve"])


if __name__ == "__main__":
    unittest.main()
