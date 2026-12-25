"""A migration's rollback and a read with a staleness bound, through both
nodes of the integration cluster. Requires the integration cluster; core's
make test-localitas-python names its nodes (INTEG_NODE1_URL,
INTEG_NODE2_URL)."""

import os
import time
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API token for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"
VERSION = "20261224-000000-000"


class TestDataRollbackAndStaleness(unittest.TestCase):
    def setUp(self):
        self.node1 = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        self.node2 = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        self.db = self.node1.create_database(f"sdk_py_rollback_{time.time_ns()}")
        self.addCleanup(lambda: self.node1.delete_database(self.db["id"]))

    def test_a_rollback_through_the_other_node_runs_the_down_sql_once(self):
        db_id = self.db["id"]
        m = self.node1.apply_migration(db_id, VERSION, "notes", "CREATE TABLE IF NOT EXISTS notes (body TEXT)", "DROP TABLE notes")

        back = self.node2.rollback_database_migration(db_id, m["id"])
        self.assertEqual(back["id"], m["id"])
        self.assertIsNotNone(back.get("rolled_back_at"))
        count = self.node1.sql_query(db_id, "SELECT COUNT(*) FROM sqlite_master WHERE name = 'notes'")
        self.assertEqual(count["rows"], [[0]])
        self.assertEqual(self.node1.rollback_database_migration(db_id, m["id"]), back)

        again = self.node2.apply_migration(db_id, VERSION, "notes", "CREATE TABLE IF NOT EXISTS notes (body TEXT)", "DROP TABLE notes")
        self.assertEqual(again["id"], m["id"])
        self.assertIsNone(again.get("rolled_back_at"))
        self.node1.sql_exec(db_id, "INSERT INTO notes (body) VALUES ('back')")

        no_down = self.node1.apply_migration(db_id, "20261224-000001-000", "more", "CREATE TABLE IF NOT EXISTS more (x)")
        with self.assertRaises(APIError) as refused:
            self.node2.rollback_database_migration(db_id, no_down["id"])
        self.assertEqual(refused.exception.status_code, 409)

    def test_a_read_within_its_staleness_answers(self):
        db_id = self.db["id"]
        self.node1.sql_exec(db_id, "CREATE TABLE IF NOT EXISTS kv (k TEXT, v INTEGER)")
        self.node1.sql_exec(db_id, "INSERT INTO kv (k, v) VALUES (?, ?)", "a", 1)
        read = self.node2.sql_query(db_id, "SELECT k, v FROM kv", max_staleness=3600)
        self.assertEqual(read["rows"], [["a", 1]])


if __name__ == "__main__":
    unittest.main()
