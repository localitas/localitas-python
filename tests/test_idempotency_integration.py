"""A write sent again under its Idempotency-Key, through both nodes of the
integration cluster. Requires the integration cluster; core's make
test-localitas-python names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL)."""

import os
import time
import unittest
import uuid

from localitas_client import LocalitasClient
from localitas_client.client import APIError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API token for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"


class TestIdempotencyKey(unittest.TestCase):
    def setUp(self):
        self.node1 = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        self.node2 = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        self.db = self.node1.create_database(f"sdk_py_idempotency_{time.time_ns()}")
        self.addCleanup(lambda: self.node1.delete_database(self.db["id"]))
        self.node1.sql_exec(self.db["id"], "CREATE TABLE orders (id INTEGER PRIMARY KEY, v TEXT)")

    def orders(self):
        return self.node2.sql_query(self.db["id"], "SELECT count(*) FROM orders")["rows"]

    def test_a_write_sent_again_through_either_node_applies_once(self):
        db_id = self.db["id"]
        key = str(uuid.uuid4())
        first = self.node1.with_idempotency_key(key).sql_exec(db_id, "INSERT INTO orders (v) VALUES (?)", "a")
        self.assertEqual(first["rows_affected"], 1)
        for node in (self.node1, self.node2):
            self.assertEqual(node.with_idempotency_key(key).sql_exec(db_id, "INSERT INTO orders (v) VALUES (?)", "a"), first)
        self.assertEqual(self.orders(), [[1]])

        with self.assertRaises(APIError) as refused:
            self.node2.with_idempotency_key(key).sql_exec(db_id, "INSERT INTO orders (v) VALUES (?)", "b")
        self.assertEqual(refused.exception.status_code, 422)
        self.node2.with_idempotency_key(str(uuid.uuid4())).sql_exec(db_id, "INSERT INTO orders (v) VALUES (?)", "b")
        self.assertEqual(self.orders(), [[2]])


if __name__ == "__main__":
    unittest.main()
