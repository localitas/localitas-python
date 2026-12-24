"""Vault sharing and IDs, and time-series queries, through both nodes of the
integration cluster. Requires the integration cluster; core's make
test-localitas-python names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL)."""

import os
import time
import unittest
from datetime import datetime, timedelta, timezone

from localitas_client import LocalitasClient
from localitas_client.client import APIError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API token for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql), and bob, the second test user
# (seeds/006_integ_api_token_bob.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"
BOB_ID = "01KCN0000000000000000000B2"


def unique(prefix):
    return f"{prefix}_{time.time_ns()}"


class TestVaultSharingAndIDs(unittest.TestCase):
    def setUp(self):
        self.alice = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        self.bob = LocalitasClient(NODE2_URL).with_token(BOB_TOKEN)
        self.cred = self.alice.vault_create_credential(unique("shared"), data={"password": "s3cret"})
        self.public_id = self.cred["public_id"]
        self.addCleanup(lambda: self.alice.vault_delete_credential(self.public_id))

    def test_share_with_a_user_and_stop(self):
        self.assertEqual(self.alice.vault_list_members(self.public_id), [])
        self.alice.vault_add_member(self.public_id, user_id=BOB_ID, permission="read")
        self.assertEqual(self.alice.vault_list_members(self.public_id), [{"user_id": BOB_ID, "permission": "read"}])
        self.assertEqual(self.bob.vault_get_secrets(self.public_id), {"password": "s3cret"})

        self.alice.vault_remove_member(self.public_id, user_id=BOB_ID)
        self.assertEqual(self.alice.vault_list_members(self.public_id), [])
        with self.assertRaises(APIError):
            self.bob.vault_get_secrets(self.public_id)

    def test_a_new_id_names_the_same_credential(self):
        old = self.public_id
        new = self.alice.vault_regenerate_id(old)
        self.public_id = new
        self.assertNotEqual(new, old)
        on_node2 = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        self.assertEqual(on_node2.vault_get_credential(new)["name"], self.cred["name"])
        self.assertEqual(on_node2.vault_get_secrets(new), {"password": "s3cret"})
        with self.assertRaises(APIError):
            on_node2.vault_get_credential(old)


class TestQueryMetrics(unittest.TestCase):
    def test_points_written_through_one_node_read_through_the_other(self):
        metric = unique("sdk.python.query")
        writer = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        reader = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        at = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=1)
        accepted = writer.ingest_metrics([
            {"name": metric, "value": 1.5, "type": "gauge", "tags": {"host": "a"}, "timestamp": at.isoformat()},
            {"name": metric, "value": 2.5, "type": "gauge", "tags": {"host": "b"}, "timestamp": at.isoformat()},
        ])
        self.assertEqual(accepted, 2)

        series = reader.query_metrics(metric, from_time=at - timedelta(minutes=5), to_time=at + timedelta(minutes=5))
        self.assertEqual(sorted((s["tags"]["host"], [p["value"] for p in s["points"]]) for s in series),
                         [("a", [1.5]), ("b", [2.5])])

        only_b = reader.query_metrics(metric, from_time=at - timedelta(minutes=5), tags={"host": "b"})
        self.assertEqual([(s["metric"], s["tags"], [p["value"] for p in s["points"]]) for s in only_b],
                         [(metric, {"host": "b"}, [2.5])])

        self.assertEqual(reader.query_metrics(metric, from_time=at + timedelta(minutes=1)), [])


if __name__ == "__main__":
    unittest.main()
