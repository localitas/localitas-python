"""Embedded-style SQL migration runner — mirrors the Go client's migrator.go.

Loads ``.sql`` files from a directory, tracks applied versions in a
``schema_migrations`` table, which reaches its current shape through
migrations of its own (bookkeeping.py), and applies pending migrations
idempotently.
Run this at app startup and from your ``POST /migrations/run`` endpoint.

Filenames must match the platform timestamp format:
``YYYYMMDD-HHMMSS-MMM-description.sql`` (or legacy ``NNN_description.sql``).
"""

import logging
import os
import re
import time

from .bookkeeping import (
    BOOKKEEPING_MIGRATIONS,
    MIGRATIONS_TABLE_GENESIS,
    RECORD_MIGRATION_ONCE,
    record_statement,
)

_TIMESTAMP_RE = re.compile(r"^(\d{8})-(\d{6})-(\d{3})-(.+)\.sql$")
_LEGACY_RE = re.compile(r"^(\d+)_(.+)\.sql$")

_log = logging.getLogger(__name__)

_VERSION_RECORDED = "SELECT 1 FROM schema_migrations WHERE version = ?"


class Migrator:
    """Applies SQL migrations from ``migrations_dir`` against a database.

    ``exec_sql(sql, *args)`` and ``query_sql(sql, *args)`` run one statement;
    ``exec_tx(statements, unless_exists)`` applies a list of ``(sql, args)``
    pairs as one transaction unless the ``(sql, args)`` query
    ``unless_exists`` returns a row, and returns a dict whose ``"skipped"``
    is true when it applied nothing for that reason. ``for_database`` binds
    all three to a database through the client::

        Migrator.for_database("migrations", client, db_id).run()
    """

    def __init__(self, migrations_dir, exec_sql, query_sql, exec_tx):
        self._dir = migrations_dir
        self._exec = exec_sql
        self._query = query_sql
        self._exec_tx = exec_tx
        self._migrations = _load_migrations(migrations_dir)

    @classmethod
    def for_database(cls, migrations_dir, client, db_id):
        """A Migrator for database ``db_id`` through ``client`` (a
        LocalitasClient): each migration is one conditional transaction."""

        def exec_tx(statements, unless_exists):
            sql, args = unless_exists
            return client.sql_transaction(
                db_id,
                [{"sql": s, "args": list(a)} for s, a in statements],
                unless_exists={"sql": sql, "args": list(args)},
            )

        return cls(
            migrations_dir,
            lambda sql, *a: client.sql_exec(db_id, sql, *a),
            lambda sql, *a: client.sql_query(db_id, sql, *a),
            exec_tx,
        )

    def run(self):
        """Apply every pending migration. Each is one transaction that records
        its version before its statements, so it applies whole or not at all,
        and of several nodes migrating at once exactly one applies it. The
        transaction is conditional on the version not being recorded yet: core
        skips the others' transactions, which leaves no failed write in its
        replicated log. A core without conditional transactions fails them on
        the version's primary key instead: a migration whose transaction
        failed but whose version is then found recorded was applied by
        another node."""
        self._exec(MIGRATIONS_TABLE_GENESIS)

        result = self._query("SELECT version FROM schema_migrations")
        applied = {row[0] for row in (result or {}).get("rows") or []}

        for version, name, sql in self._migrations:
            if version in applied:
                continue
            try:
                if self._apply(version, name, sql):
                    _log.info("migration %s_%s was applied by another node", version, name)
            except Exception as exc:  # noqa: BLE001
                if self._recorded(version):
                    _log.info("migration %s_%s was applied by another node", version, name)
                    continue
                if not _is_idempotent_error(exc):
                    raise
                # The schema change is in place without its version row (a
                # database migrated before migrations were atomic).
                self._repair(version, name, sql)

    def _apply(self, version, name, sql):
        """Apply one migration; True when it was skipped because its version
        was already recorded."""
        record = (record_statement(version), (version, name, int(time.time())))
        result = self._exec_tx(
            [record] + [(stmt, ()) for stmt in _split_sql(sql)],
            (_VERSION_RECORDED, (version,)),
        )
        return bool((result or {}).get("skipped"))

    def _repair(self, version, name, sql):
        for stmt in _split_sql(sql):
            try:
                self._exec(stmt)
            except Exception as exc:  # noqa: BLE001
                if not _is_idempotent_error(exc):
                    raise
        self._exec(RECORD_MIGRATION_ONCE, version, name, int(time.time()))

    def _recorded(self, version):
        """True when ``version`` is recorded as applied."""
        try:
            result = self._query(_VERSION_RECORDED, version)
        except Exception:  # noqa: BLE001
            return False
        return bool((result or {}).get("rows"))


def _load_migrations(migrations_dir):
    migrations = []
    for fname in sorted(os.listdir(migrations_dir)):
        if not fname.endswith(".sql"):
            continue
        version, name = _parse_filename(fname)
        with open(os.path.join(migrations_dir, fname), "r", encoding="utf-8") as fh:
            migrations.append((version, name, fh.read()))
    migrations.sort(key=lambda m: m[0])
    return list(BOOKKEEPING_MIGRATIONS) + migrations


def _parse_filename(fname):
    m = _TIMESTAMP_RE.match(fname)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}", m.group(4)
    m = _LEGACY_RE.match(fname)
    if m:
        return m.group(1), m.group(2)
    raise ValueError(
        f"migration filename {fname!r} must match YYYYMMDD-HHMMSS-MMM-name.sql or NNN_name.sql"
    )


def _split_sql(raw):
    """Split SQL into statements on top-level semicolons, respecting string
    literals, line comments, and BEGIN/END blocks (triggers)."""
    stmts = []
    buf = []
    depth = 0
    in_string = False
    string_char = ""
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if in_string:
            buf.append(ch)
            if ch == string_char:
                if i + 1 < n and raw[i + 1] == string_char:
                    buf.append(raw[i + 1])
                    i += 1
                else:
                    in_string = False
            i += 1
            continue
        if ch in ("'", '"'):
            in_string = True
            string_char = ch
            buf.append(ch)
            i += 1
            continue
        if ch == "-" and i + 1 < n and raw[i + 1] == "-":
            while i < n and raw[i] != "\n":
                i += 1
            buf.append("\n")
            continue
        upper = raw[i:].upper()
        if upper.startswith("BEGIN") and (i + 5 >= n or not _is_ident(raw[i + 5])):
            depth += 1
        if upper.startswith("END") and (i + 3 >= n or not _is_ident(raw[i + 3])) and depth > 0:
            depth -= 1
        if ch == ";" and depth == 0:
            s = "".join(buf).strip()
            if s:
                stmts.append(s)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _is_ident(ch):
    return ch.isalnum() or ch == "_"


def _is_idempotent_error(exc):
    s = str(exc)
    return (
        "duplicate column name" in s
        or ("table" in s and "already exists" in s)
        or ("index" in s and "already exists" in s)
    )
