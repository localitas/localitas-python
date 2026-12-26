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



class CuttingProxy:
    """A TCP proxy to a node that cuts the first connection sending it more
    than cut_after bytes, as a dropped Wi-Fi cuts an upload mid-part."""

    def __init__(self, node_url, cut_after):
        import socket
        import threading
        parsed = urllib.parse.urlparse(node_url)
        self.target = (parsed.hostname, parsed.port)
        self.cut_after, self.cuts = cut_after, 0
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        self.lock = threading.Lock()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        import socket
        import threading
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            upstream = socket.create_connection(self.target)
            threading.Thread(target=self._pump, args=(client, upstream, True), daemon=True).start()
            threading.Thread(target=self._pump, args=(upstream, client, False), daemon=True).start()

    def _pump(self, src, dst, upward):
        sent = 0
        try:
            while True:
                b = src.recv(65536)
                if not b:
                    break
                sent += len(b)
                if upward and sent > self.cut_after:
                    with self.lock:
                        cut = self.cuts == 0
                        if cut:
                            self.cuts += 1
                    if cut:
                        dst.sendall(b[:len(b) - (sent - self.cut_after)])
                        break
                dst.sendall(b)
        except OSError:
            pass
        finally:
            for sock in (src, dst):
                try:
                    sock.close()
                except OSError:
                    pass

    def close(self):
        self.listener.close()


class TestUploadFile(unittest.TestCase):
    def test_an_upload_cut_off_mid_part_goes_on_from_where_core_is(self):
        data = os.urandom(20 * 1024 * 1024)
        name = f"sdk-py-upload-{time.time_ns()}.bin"
        proxy = CuttingProxy(NODE1_URL, 4 * 1024 * 1024)
        self.addCleanup(proxy.close)
        node = LocalitasClient(proxy.url).with_token(INTEG_TOKEN).upload_file("root", name, data)
        self.assertEqual(proxy.cuts, 1)
        self.assertEqual((node["name"], node["size"]), (name, len(data)))
        self.assertEqual(content(NODE2_URL, INTEG_TOKEN, node["id"]), data)

    def test_a_taken_name_is_refused_unless_renamed(self):
        name = f"sdk-py-upload-taken-{time.time_ns()}.txt"
        client = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        first = client.upload_file("root", name, b"first")
        with self.assertRaises(APIError) as taken:
            client.upload_file("root", name, b"again")
        self.assertEqual(taken.exception.status_code, 409)
        renamed = client.upload_file("root", name, b"again", conflict="rename")
        self.assertNotEqual((renamed["id"], renamed["name"]), (first["id"], name))
        replaced = client.upload_file("root", name, b"replaced", conflict="replace")
        self.assertEqual(replaced["id"], first["id"])
        self.assertEqual(content(NODE1_URL, INTEG_TOKEN, first["id"]), b"replaced")
