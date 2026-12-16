"""Migrator against a real SQLite database: atomic, run-once migrations."""

import os
import sqlite3
import tempfile
import threading
import unittest

from localitas_client.migrator import Migrator


SEED = {
    "20260101-000000-000-tables.sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);",
    "20260102-000000-000-seed.sql": "INSERT INTO items (name) VALUES ('default');",
    "20260103-000000-000-column.sql": "ALTER TABLE items ADD COLUMN color TEXT;",
}


def write_migrations(files):
    d = tempfile.mkdtemp()
    for name, sql in files.items():
        with open(os.path.join(d, name), "w", encoding="utf-8") as fh:
            fh.write(sql)
    return d


def sqlite_migrator(migrations_dir, db_path, conditional=True):
    """A Migrator whose callables run on their own SQLite connection. Its
    transactions honour unless_exists as core does: the query runs inside the
    transaction, first, and a row means nothing applies. conditional=False
    ignores it, as a core without conditional transactions would."""
    conn = sqlite3.connect(db_path, timeout=10, isolation_level=None, check_same_thread=False)

    def exec_sql(sql, *args):
        conn.execute(sql, args)

    def query_sql(sql, *args):
        # A core before 2026-11-19 answers an empty result with rows null.
        return {"rows": [list(r) for r in conn.execute(sql, args).fetchall()] or None}

    def exec_tx(statements, unless_exists):
        conn.execute("BEGIN IMMEDIATE")
        try:
            sql, args = unless_exists
            if conditional and conn.execute(sql, args).fetchone() is not None:
                conn.execute("ROLLBACK")
                return {"skipped": True}
            for sql, args in statements:
                conn.execute(sql, args)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
        return {"rows_affected": len(statements)}

    return Migrator(migrations_dir, exec_sql, query_sql, exec_tx), conn


def rows(db_path, sql):
    conn = sqlite3.connect(db_path)
    try:
        return [r[0] for r in conn.execute(sql).fetchall()]
    finally:
        conn.close()


BOOKKEEPING = "00000000-000000-000"
CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def columns(db_path):
    return rows(db_path, "SELECT name FROM pragma_table_info('schema_migrations') ORDER BY cid")


def migration_records(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("SELECT version, id, name, created_at FROM schema_migrations ORDER BY version").fetchall()
    finally:
        conn.close()


def ulid_millis(s):
    """The Unix millisecond a ULID was made at, or None for no ULID."""
    if len(s) != 26 or any(c not in CROCKFORD for c in s):
        return None
    ms = 0
    for c in s[:10]:
        ms = ms << 5 | CROCKFORD.index(c)
    return ms


class TestMigrator(unittest.TestCase):
    def setUp(self):
        self.db = os.path.join(tempfile.mkdtemp(), "app.sqlitedb")

    def test_applies_every_migration_once(self):
        m, _ = sqlite_migrator(write_migrations(SEED), self.db)
        m.run()
        m.run()
        self.assertEqual(rows(self.db, "SELECT name FROM items"), ["default"])
        self.assertEqual(
            rows(self.db, "SELECT version FROM schema_migrations ORDER BY version"),
            [BOOKKEEPING, "20260101-000000-000", "20260102-000000-000", "20260103-000000-000"],
        )

    def test_upgrades_an_old_bookkeeping_table_through_a_migration(self):
        """A database whose migrations were recorded before records had IDs is
        brought to the new shape by a migration, recorded like any other:
        every record keeps its version and name, is made when it was applied,
        with a ULID of that moment, and no migration runs again."""
        conn = sqlite3.connect(self.db)
        for stmt in (
            "CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL)",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, color TEXT)",
            "INSERT INTO items (name) VALUES ('default')",
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES "
            "('20260101-000000-000', 'tables', 1767225601), ('20260102-000000-000', 'seed', 1767312002), "
            "('20260103-000000-000', 'column', 1767398403)",
        ):
            conn.execute(stmt)
        conn.commit()
        conn.close()

        m, _ = sqlite_migrator(write_migrations(SEED), self.db)
        m.run()

        self.assertEqual(columns(self.db), ["version", "id", "name", "created_at"])
        self.assertEqual(rows(self.db, "SELECT name FROM items"), ["default"])
        records = migration_records(self.db)
        self.assertEqual([r[0] for r in records], [BOOKKEEPING, "20260101-000000-000", "20260102-000000-000", "20260103-000000-000"])
        self.assertEqual(records[0][2], "schema_migrations_ids")
        want = {
            "20260101-000000-000": ("tables", 1767225601),
            "20260102-000000-000": ("seed", 1767312002),
            "20260103-000000-000": ("column", 1767398403),
        }
        for version, record_id, name, created_at in records:
            self.assertIsNotNone(ulid_millis(record_id), f"{version}: {record_id!r} is not a ULID")
            if version in want:
                self.assertEqual((name, created_at), want[version])
                self.assertEqual(ulid_millis(record_id), created_at * 1000)
        self.assertEqual(len({r[1] for r in records}), len(records))

        m.run()
        self.assertEqual(migration_records(self.db), records)

    def test_a_new_database_gets_the_new_shape_through_the_migration(self):
        """A new database gets the new shape through the same migration,
        applied first, and every record has a ULID of the moment it was made."""
        m, _ = sqlite_migrator(write_migrations(SEED), self.db)
        m.run()
        self.assertEqual(columns(self.db), ["version", "id", "name", "created_at"])
        records = migration_records(self.db)
        self.assertEqual([r[0] for r in records], [BOOKKEEPING, "20260101-000000-000", "20260102-000000-000", "20260103-000000-000"])
        for version, record_id, _, created_at in records:
            self.assertGreater(created_at, 0)
            self.assertEqual(ulid_millis(record_id), created_at * 1000, version)

    def test_stale_node_is_skipped(self):
        d = write_migrations(SEED)
        first, _ = sqlite_migrator(d, self.db)
        first.run()
        stale, _ = sqlite_migrator(d, self.db)
        for version, name, sql in stale._migrations:
            self.assertTrue(stale._apply(version, name, sql), f"{version} must be skipped, not failed")
        self.assertEqual(rows(self.db, "SELECT name FROM items"), ["default"])

    def test_stale_node_on_a_core_without_conditions_does_not_reapply(self):
        """Its transactions fail (on the version, or, for the bookkeeping
        migration, on the shape the first node gave the table), change
        nothing, and find the migration recorded, which run treats as done."""
        d = write_migrations(SEED)
        first, _ = sqlite_migrator(d, self.db)
        first.run()
        stale, _ = sqlite_migrator(d, self.db, conditional=False)
        for version, name, sql in stale._migrations:
            with self.assertRaises(Exception):
                stale._apply(version, name, sql)
            self.assertTrue(stale._recorded(version), version)
        stale.run()
        self.assertEqual(rows(self.db, "SELECT name FROM items"), ["default"])

    def test_concurrent_runners_apply_each_migration_once(self):
        d = write_migrations(SEED)
        sqlite3.connect(self.db).close()
        errors = []

        def run():
            m, _ = sqlite_migrator(d, self.db)
            try:
                m.run()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=run) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(rows(self.db, "SELECT name FROM items"), ["default"])

    def test_failed_migration_changes_nothing(self):
        broken = write_migrations({
            "20260101-000000-000-tables.sql": "CREATE TABLE items (id INTEGER PRIMARY KEY);",
            "20260102-000000-000-two.sql": "ALTER TABLE items ADD COLUMN a TEXT; INSERT INTO missing VALUES (1);",
        })
        m, _ = sqlite_migrator(broken, self.db)
        with self.assertRaisesRegex(Exception, "no such table: missing"):
            m.run()
        self.assertEqual(rows(self.db, "SELECT name FROM pragma_table_info('items')"), ["id"])
        self.assertEqual(
            rows(self.db, "SELECT version FROM schema_migrations ORDER BY version"),
            [BOOKKEEPING, "20260101-000000-000"],
        )

    def test_records_schema_already_in_place(self):
        conn = sqlite3.connect(self.db)
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, color TEXT)")
        conn.commit()
        conn.close()
        m, _ = sqlite_migrator(write_migrations({
            "20260101-000000-000-tables.sql": "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT);",
            "20260103-000000-000-column.sql": "ALTER TABLE items ADD COLUMN color TEXT;",
        }), self.db)
        m.run()
        self.assertEqual(
            rows(self.db, "SELECT version FROM schema_migrations ORDER BY version"),
            [BOOKKEEPING, "20260101-000000-000", "20260103-000000-000"],
        )

    def test_reports_bad_sql(self):
        m, _ = sqlite_migrator(write_migrations({
            "20260101-000000-000-bad.sql": "CREATE TABLEX items (id INTEGER);",
        }), self.db)
        with self.assertRaisesRegex(Exception, "syntax error"):
            m.run()


if __name__ == "__main__":
    unittest.main()
