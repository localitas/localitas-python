"""A whole database exported through one node of the integration cluster
and imported through the other. Requires the integration cluster; core's
make test-localitas-python names its nodes (INTEG_NODE1_URL,
INTEG_NODE2_URL)."""

import io
import os
import sqlite3
import tempfile
import time
import unittest

from localitas_client import LocalitasClient
from localitas_client.client import APIError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API token for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"


class TestDataExportImport(unittest.TestCase):
    def setUp(self):
        self.node1 = LocalitasClient(NODE1_URL).with_token(INTEG_TOKEN)
        self.node2 = LocalitasClient(NODE2_URL).with_token(INTEG_TOKEN)
        self.db = self.node1.create_database(f"sdk_py_export_{time.time_ns()}")
        self.addCleanup(lambda: self.node1.delete_database(self.db["id"]))
        self.node1.sql_exec(self.db["id"], "CREATE TABLE notes (body TEXT, photo BLOB)")
        self.node1.sql_exec(self.db["id"], "INSERT INTO notes (rowid, body, photo) VALUES (3, 'three', x'00ff'), (8, 'eight', NULL)")

    def imported(self, src):
        db = self.node1.import_database(f"sdk_py_imported_{time.time_ns()}", src)
        self.addCleanup(lambda: self.node1.delete_database(db["id"]))
        rows = self.node2.sql_query(db["id"], "SELECT rowid, body, hex(photo) FROM notes ORDER BY rowid")["rows"]
        self.assertEqual(rows, [[3, "three", "00FF"], [8, "eight", ""]])
        return db

    def test_an_export_to_a_path_is_a_sqlite_file_that_imports_back(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "notes.sqlitedb")
            written = self.node2.export_database(self.db["id"], path)
            self.assertEqual(written, os.path.getsize(path))
            self.assertEqual(os.listdir(tmp), ["notes.sqlitedb"])
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute("SELECT count(*) FROM notes").fetchone(), (2,))
                names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE name LIKE '\\_%' ESCAPE '\\'")]
                self.assertEqual(names, [])
            self.imported(path)

    def test_an_export_to_a_file_object_imports_back_as_bytes_and_as_a_stream(self):
        buf = io.BytesIO()
        written = self.node2.export_database(self.db["id"], buf)
        self.assertEqual(written, len(buf.getvalue()))
        self.assertTrue(buf.getvalue().startswith(b"SQLite format 3\x00"))
        self.imported(buf.getvalue())
        self.imported(io.BytesIO(buf.getvalue()))

    def test_refusals(self):
        with self.assertRaises(APIError) as refused:
            self.node2.import_database("not_a_database", b"not a database")
        self.assertEqual(refused.exception.status_code, 400)
        with self.assertRaises(APIError) as missing:
            self.node2.export_database("db_01NOSUCHDATABASE00000000", io.BytesIO())
        self.assertEqual(missing.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()
