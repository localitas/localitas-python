"""Copying files and storage quotas through both nodes of the integration
cluster. Requires the integration cluster; core's make test-localitas-python
names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL)."""

import json
import os
import time
import unittest
import urllib.parse
from urllib.request import Request, urlopen

from localitas_client import LocalitasClient
from localitas_client.client import APIError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API tokens for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql), and bob, the second test user
# (seeds/006_integ_api_token_bob.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
BOB_TOKEN = "lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222"
BOB_ID = "01KCN0000000000000000000B2"


def upload(node_url, token, name, content):
    query = urllib.parse.urlencode({"name": name, "parent_id": "root"})
    req = Request(f"{node_url}/apps/filesystem/api/nodes?{query}", data=content, method="POST")
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Content-Type", "application/octet-stream")
    with urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def content(node_url, token, node_id):
    req = Request(f"{node_url}/apps/filesystem/api/nodes/{urllib.parse.quote(node_id, safe='')}/content")
    req.add_header("Authorization", f"Bearer {token}")
    with urlopen(req, timeout=30) as resp:
        return resp.read()


class TestCopyNode(unittest.TestCase):
    def test_a_file_written_through_one_node_is_copied_through_the_other(self):
        stamp = time.time_ns()
        src = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-copy-{stamp}.txt", b"the original bytes")
        other = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-other-{stamp}.txt", b"other bytes")
        copier = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)

        cp = copier.copy_node(src["id"], parent_id="root", name=f"sdk-py-copy-{stamp}-2.txt")
        self.assertNotEqual(cp["id"], src["id"])
        self.assertEqual((cp["size"], cp["kind"]), (src["size"], src["kind"]))
        self.assertEqual(content(NODE1_URL, INTEG_TOKEN, cp["id"]), b"the original bytes")

        with self.assertRaises(APIError) as taken:
            copier.copy_node(src["id"], parent_id="root", name=other["name"])
        self.assertEqual(taken.exception.status_code, 409)
        replaced = copier.copy_node(src["id"], parent_id="root", name=other["name"], replace=True)
        self.assertEqual(replaced["id"], other["id"])
        self.assertEqual(content(NODE1_URL, INTEG_TOKEN, other["id"]), b"the original bytes")


class TestQuota(unittest.TestCase):
    def test_an_admin_sets_it_the_person_reads_it_and_a_copy_past_it_is_refused(self):
        admin = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        bob = LocalitasClient(NODE2_URL).with_token(BOB_TOKEN)
        self.addCleanup(lambda: admin.set_user_quota(BOB_ID, None))

        before = bob.quota()
        data = b"q" * 4096
        f = upload(NODE2_URL, BOB_TOKEN, f"sdk-py-quota-{time.time_ns()}.bin", data)
        limit = before["used_bytes"] + len(data) + 1024
        set_ = admin.set_user_quota(BOB_ID, limit)
        self.assertTrue(set_["quota_set"])
        self.assertEqual(set_["quota_bytes"], limit)
        self.assertGreaterEqual(set_["used_bytes"], before["used_bytes"] + len(data))
        self.assertEqual(bob.quota(), set_)
        self.assertEqual(admin.user_quota(BOB_ID), set_)

        with self.assertRaises(APIError) as past:
            bob.copy_node(f["id"], parent_id="root", name=f["name"] + ".copy")
        self.assertEqual(past.exception.status_code, 507)

        self.assertFalse(admin.set_user_quota(BOB_ID, None)["quota_set"])


if __name__ == "__main__":
    unittest.main()


class TestShareItems(unittest.TestCase):
    def test_items_are_shared_together_or_not_at_all(self):
        stamp = time.time_ns()
        alice = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        a = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-share-a-{stamp}.txt", b"a")
        b = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-share-b-{stamp}.txt", b"b")
        self.assertEqual(alice.share_items([a["id"], b["id"]], "read", user_id=BOB_ID), 2)
        self.assertEqual(content(NODE1_URL, BOB_TOKEN, b["id"]), b"b")
        c = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-share-c-{stamp}.txt", b"c")
        bobs = upload(NODE1_URL, BOB_TOKEN, f"sdk-py-share-bobs-{stamp}.txt", b"bob's")
        with self.assertRaises(APIError) as refused:
            alice.share_items([c["id"], bobs["id"]], "read", user_id=BOB_ID)
        self.assertTrue(400 <= refused.exception.status_code < 500)
        with self.assertRaises(Exception):
            content(NODE1_URL, BOB_TOKEN, c["id"])

    def test_a_nested_groups_members_are_listed_whole(self):
        ids = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN).group_member_ids("01KCN0000000000000000000V5")
        self.assertEqual(sorted(ids), ["01KCN0000000000000000000A1", "01KCN0000000000000000000B2", "01KCN0000000000000000000C3"])


class TestAddToMyFiles(unittest.TestCase):
    def test_a_share_added_to_bobs_files_reads_until_the_share_ends(self):
        item = upload(NODE1_URL, INTEG_TOKEN, f"sdk-py-add-{time.time_ns()}.txt", b"shared bytes")
        LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN).share_items([item["id"]], "read", user_id=BOB_ID)
        link = LocalitasClient(NODE1_URL).with_token(BOB_TOKEN).add_to_my_files(item["id"])
        self.assertEqual((link["kind"], link["link_target_id"], link["target_kind"], link["name"]),
                         ("link", item["id"], "file", item["name"]))
        self.assertEqual(content(NODE2_URL, BOB_TOKEN, link["id"]), b"shared bytes")
