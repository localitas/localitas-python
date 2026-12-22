"""Data integrity through both nodes of the integration cluster: what the SDK
writes through one node, the other node answers exactly, once. Requires the
integration cluster; core's make test-localitas-python names its nodes
(INTEG_NODE1_URL, INTEG_NODE2_URL)."""

import json
import math
import os
import socket
import tempfile
import threading
import time
import unittest
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from localitas_client import LocalitasClient, Migrator
from localitas_client.automation import CreateAutomationRequest, DAGConfig, HTTPSettings, http_node
from localitas_client.client import APIError
from localitas_client.dbapi import Connection, DatabaseError

NODE1_URL = os.environ["INTEG_NODE1_URL"]
NODE2_URL = os.environ["INTEG_NODE2_URL"]
# The integration cluster's seeded API token for alice@test.local, an admin
# (core seeds/005_integ_api_token.sql).
INTEG_TOKEN = "lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2"

MIGRATION_VERSION = "20260301-000000-000"
MIGRATION = """
CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, balance INTEGER NOT NULL CHECK (balance >= 0));
CREATE TABLE ledger (op_id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, amount INTEGER NOT NULL);
CREATE TABLE vals (id INTEGER PRIMARY KEY, i INTEGER, f REAL, x, t TEXT, b BLOB);
INSERT INTO accounts (id, name, balance) VALUES (1, 'alice', 100), (2, 'bob', 0);
"""

# How long a change made through one node may take to show where only a
# follower's own copy answers (cluster settings' running values).
FOLLOW_DEADLINE = 10.0


def unique(prefix: str) -> str:
    return f"{prefix}_{time.time_ns()}"


def nodes() -> tuple[LocalitasClient, LocalitasClient]:
    return LocalitasClient(NODE1_URL, INTEG_TOKEN), LocalitasClient(NODE2_URL, INTEG_TOKEN)


def lan_address() -> str:
    """This Mac's LAN address: an automation's url may not name a node's own
    loopback, so an endpoint core calls listens here (core's own
    integration tests do the same, externalListener)."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("192.0.2.1", 9))
        return s.getsockname()[0]


@dataclass(frozen=True)
class Account:
    id: int
    name: str
    balance: int


@dataclass(frozen=True)
class Transfer:
    op_id: str
    source: int
    target: int
    amount: int

    def statements(self) -> list[dict]:
        return [
            {"sql": "UPDATE accounts SET balance = balance - ? WHERE id = ?", "args": [self.amount, self.source]},
            {"sql": "UPDATE accounts SET balance = balance + ? WHERE id = ?", "args": [self.amount, self.target]},
            {"sql": "INSERT INTO ledger (op_id, account_id, amount) VALUES (?, ?, ?)",
             "args": [self.op_id, self.source, -self.amount]},
        ]

    def unless_done(self) -> dict:
        return {"sql": "SELECT 1 FROM ledger WHERE op_id = ?", "args": [self.op_id]}


class MigratedDatabase(unittest.TestCase):
    """Each test gets its own database, created and migrated through node 2."""

    def setUp(self):
        self.n1, self.n2 = nodes()
        self.db = self.n2.create_database(unique("py_integrity"))["id"]
        self.addCleanup(self.n1.delete_database, self.db)
        migrations = tempfile.mkdtemp()
        with open(os.path.join(migrations, f"{MIGRATION_VERSION}-accounts.sql"), "w", encoding="utf-8") as fh:
            fh.write(MIGRATION)
        Migrator.for_database(migrations, self.n2, self.db).run()

    def accounts(self, client: LocalitasClient) -> list[Account]:
        rows = client.sql_query(self.db, "SELECT id, name, balance FROM accounts ORDER BY id")["rows"]
        return [Account(*row) for row in rows]

    def ledger(self, client: LocalitasClient) -> list[list]:
        return client.sql_query(self.db, "SELECT op_id, account_id, amount FROM ledger ORDER BY op_id")["rows"]

    def assertBothNodes(self, accounts: list[Account], ledger: list[list]):
        for client in (self.n1, self.n2):
            self.assertEqual(self.accounts(client), accounts, client.base_url)
            self.assertEqual(self.ledger(client), ledger, client.base_url)


class TestDatabaseIntegrity(MigratedDatabase):
    def test_a_migration_applied_through_node_2_reads_on_node_1(self):
        self.assertEqual(self.accounts(self.n1), [Account(1, "alice", 100), Account(2, "bob", 0)])
        versions = self.n1.sql_query(self.db, "SELECT version FROM schema_migrations ORDER BY version")["rows"]
        self.assertEqual(versions, [["00000000-000000-000"], [MIGRATION_VERSION]])
        tables = sorted(t["name"] for t in self.n1.list_tables(self.db))
        self.assertEqual(tables, ["accounts", "ledger", "schema_migrations", "vals"])

    def test_a_migration_run_again_through_node_1_changes_nothing(self):
        migrations = tempfile.mkdtemp()
        with open(os.path.join(migrations, f"{MIGRATION_VERSION}-accounts.sql"), "w", encoding="utf-8") as fh:
            fh.write(MIGRATION)
        Migrator.for_database(migrations, self.n1, self.db).run()
        self.assertBothNodes([Account(1, "alice", 100), Account(2, "bob", 0)], [])

    def test_a_committed_transaction_is_whole_on_both_nodes(self):
        t = Transfer(unique("op"), source=1, target=2, amount=30)
        answer = self.n2.sql_transaction(self.db, t.statements())
        self.assertEqual(answer["rows_affected"], 3)
        self.assertFalse(answer.get("skipped", False))
        self.assertBothNodes([Account(1, "alice", 70), Account(2, "bob", 30)], [[t.op_id, 1, -30]])

    def test_a_transaction_committed_through_dbapi_is_whole_on_both_nodes(self):
        conn = Connection(self.n2, self.db)
        conn.autocommit = False
        cur = conn.cursor()
        t = Transfer(unique("op"), source=1, target=2, amount=40)
        for st in t.statements():
            cur.execute(st["sql"], st["args"])
        self.assertBothNodes([Account(1, "alice", 100), Account(2, "bob", 0)], [])
        conn.commit()
        self.assertBothNodes([Account(1, "alice", 60), Account(2, "bob", 40)], [[t.op_id, 1, -40]])

    def test_a_transaction_that_fails_applies_nothing_on_either_node(self):
        t = Transfer(unique("op"), source=2, target=1, amount=500)
        statements = [t.statements()[1], t.statements()[2], t.statements()[0]]
        with self.assertRaises(APIError) as ctx:
            self.n2.sql_transaction(self.db, statements)
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertIn("CHECK", ctx.exception.body)
        self.assertBothNodes([Account(1, "alice", 100), Account(2, "bob", 0)], [])

    def test_a_transaction_rolled_back_through_dbapi_sends_nothing(self):
        conn = Connection(self.n1, self.db)
        conn.autocommit = False
        cur = conn.cursor()
        for st in Transfer(unique("op"), source=1, target=2, amount=10).statements():
            cur.execute(st["sql"], st["args"])
        conn.rollback()
        conn.commit()
        self.assertBothNodes([Account(1, "alice", 100), Account(2, "bob", 0)], [])

    def test_a_dbapi_commit_that_fails_applies_nothing(self):
        conn = Connection(self.n2, self.db)
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute("INSERT INTO ledger (op_id, account_id, amount) VALUES (?, ?, ?)", ["dup", 1, 1])
        cur.execute("INSERT INTO ledger (op_id, account_id, amount) VALUES (?, ?, ?)", ["dup", 1, 2])
        with self.assertRaises(DatabaseError):
            conn.commit()
        self.assertBothNodes([Account(1, "alice", 100), Account(2, "bob", 0)], [])

    def test_a_conditional_write_retried_through_the_other_node_applies_once(self):
        t = Transfer(unique("op"), source=1, target=2, amount=25)
        first = self.n1.sql_transaction(self.db, t.statements(), t.unless_done())
        self.assertFalse(first.get("skipped", False))
        for client in (self.n2, self.n1, self.n2):
            retry = client.sql_transaction(self.db, t.statements(), t.unless_done())
            self.assertTrue(retry.get("skipped"), retry)
            self.assertEqual(retry["rows_affected"], 0)
        self.assertBothNodes([Account(1, "alice", 75), Account(2, "bob", 25)], [[t.op_id, 1, -25]])

    def test_a_conditional_write_sent_to_both_nodes_at_once_applies_once(self):
        t = Transfer(unique("op"), source=1, target=2, amount=5)
        barrier = threading.Barrier(4)
        answers, errors = [], []

        def send(client: LocalitasClient):
            barrier.wait(timeout=30)
            try:
                answers.append(client.sql_transaction(self.db, t.statements(), t.unless_done()))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=send, args=(c,)) for c in (self.n1, self.n2, self.n1, self.n2)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(bool(a.get("skipped")) for a in answers), [False, True, True, True], answers)
        self.assertBothNodes([Account(1, "alice", 95), Account(2, "bob", 5)], [[t.op_id, 1, -5]])


INTEGERS = [0, 1, -1, 2**53, 2**53 + 1, -(2**53 + 1), 2**63 - 1, -(2**63)]
FLOATS = [0.1, -2.5, 1.7976931348623157e308, 5e-324, 2.2250738585072014e-308, 123456.789012345]
TEXTS = ["", "plain", "a\x00b", "nul at end\x00", "😀 emoji 👨‍👩‍👧 family", "日本語テキスト", "  ",
         "quote ' double \" back \\ tab \t newline \n", "\U0010ffff"]
BLOBS = [b"", b"\x00", bytes(range(256)), "😀".encode("utf-8"), b"\xff\xfe\xfd"]


class TestTypedValues(MigratedDatabase):
    """Values written through node 2 read back through node 1 exactly: the
    SDK's JSON and core's Raft entry both carry them."""

    def test_int64_extremes_round_trip_exactly(self):
        for n, value in enumerate(INTEGERS):
            self.n2.sql_exec(self.db, "INSERT INTO vals (id, i) VALUES (?, ?)", n, value)
        rows = self.n1.sql_query(self.db, "SELECT i, typeof(i), CAST(i AS TEXT) FROM vals ORDER BY id")["rows"]
        self.assertEqual(rows, [[v, "integer", str(v)] for v in INTEGERS])
        for row in rows:
            self.assertIsInstance(row[0], int)
        found = self.n1.sql_query(self.db, "SELECT id FROM vals WHERE i = ?", 2**53 + 1)["rows"]
        self.assertEqual(found, [[INTEGERS.index(2**53 + 1)]])

    def test_int64_extremes_round_trip_in_a_transaction(self):
        self.n2.sql_transaction(self.db, [
            {"sql": "INSERT INTO vals (id, i) VALUES (?, ?)", "args": [n, v]} for n, v in enumerate(INTEGERS)
        ])
        rows = self.n1.sql_query(self.db, "SELECT i FROM vals ORDER BY id")["rows"]
        self.assertEqual([r[0] for r in rows], INTEGERS)

    def test_floats_round_trip_exactly(self):
        for n, value in enumerate(FLOATS):
            self.n2.sql_exec(self.db, "INSERT INTO vals (id, f) VALUES (?, ?)", n, value)
        rows = self.n1.sql_query(self.db, "SELECT f, typeof(f) FROM vals ORDER BY id")["rows"]
        self.assertEqual(rows, [[v, "real"] for v in FLOATS])

    def test_negative_zero_keeps_its_sign(self):
        """SQLite keeps -0.0 in a column without affinity (a REAL column
        stores it as 0); core writes it as JSON -0."""
        self.n2.sql_exec(self.db, "INSERT INTO vals (id, x) VALUES (?, ?)", 1, -0.0)
        [[value, kind]] = self.n1.sql_query(self.db, "SELECT x, typeof(x) FROM vals")["rows"]
        self.assertEqual(kind, "real")
        self.assertIsInstance(value, float)
        self.assertEqual(math.copysign(1.0, value), -1.0, f"{value!r} lost its sign")

    def test_unicode_text_round_trips_exactly(self):
        for n, value in enumerate(TEXTS):
            self.n2.sql_exec(self.db, "INSERT INTO vals (id, t) VALUES (?, ?)", n, value)
        rows = self.n1.sql_query(self.db, "SELECT t, hex(t), typeof(t) FROM vals ORDER BY id")["rows"]
        self.assertEqual(rows, [[v, v.encode("utf-8").hex().upper(), "text"] for v in TEXTS])

    def test_bytes_round_trip_exactly(self):
        for n, value in enumerate(BLOBS):
            self.n2.sql_exec(self.db, "INSERT INTO vals (id, b) VALUES (?, unhex(?))", n, value.hex())
        rows = self.n1.sql_query(self.db, "SELECT hex(b), length(b), typeof(b) FROM vals ORDER BY id")["rows"]
        self.assertEqual(rows, [[v.hex().upper(), len(v), "blob"] for v in BLOBS])

    def test_an_integral_real_reads_back_as_a_float(self):
        """Core writes a REAL always with its point (2.0), so a whole real
        reads back as a float, in a REAL column and in one of no type."""
        self.n2.sql_exec(self.db, "INSERT INTO vals (id, f, x) VALUES (?, ?, ?)", 1, 2.0, 3.0)
        [[value, kind, untyped, untyped_kind]] = self.n1.sql_query(self.db, "SELECT f, typeof(f), x, typeof(x) FROM vals")["rows"]
        self.assertEqual((kind, untyped_kind), ("real", "real"))
        self.assertIsInstance(value, float, f"REAL 2.0 read back as {value!r}")
        self.assertIsInstance(untyped, float, f"REAL 3.0 read back as {untyped!r}")
        self.assertEqual((value, untyped), (2.0, 3.0))

    def test_a_blob_reads_the_same_through_query_and_the_row_route(self):
        """A BLOB reads back as its bytes through the query and the row
        routes alike, never as text: a TEXT holding the blob's base64 reads
        back as that text."""
        self.n2.sql_exec(self.db, "INSERT INTO vals (id, b, t) VALUES (?, CAST(? AS BLOB), ?)", 1, "a<b>", "YTxiPg==")
        table = next(t["id"] for t in self.n1.list_tables(self.db) if t["name"] == "vals")
        by_row = self.n1.get_row(self.db, table, "1")["values"]["b"]
        [[by_query, text]] = self.n1.sql_query(self.db, "SELECT b, t FROM vals")["rows"]
        self.assertEqual(by_row, b"a<b>")
        self.assertEqual(text, "YTxiPg==")
        self.assertNotEqual(by_query, text, "a BLOB and a TEXT read back the same")
        self.assertEqual(by_query, by_row)

    def test_bytes_bind_as_a_blob_and_read_back_as_bytes(self):
        """bytes sent as an argument, through a transaction or a row's values,
        are stored as a BLOB with every byte and read back as bytes through
        the other node."""
        self.n2.sql_exec(self.db, "INSERT INTO vals (id, b) VALUES (?, ?)", 0, BLOBS[0])
        self.n2.sql_transaction(self.db, [
            {"sql": "INSERT INTO vals (id, b) VALUES (?, ?)", "args": [n, v]} for n, v in enumerate(BLOBS) if n > 0
        ])
        table = next(t["id"] for t in self.n1.list_tables(self.db) if t["name"] == "vals")
        self.n2.insert_row(self.db, table, {"id": 100, "b": bytes(range(255, -1, -1))})
        rows = self.n1.sql_query(self.db, "SELECT b, typeof(b), hex(b) FROM vals ORDER BY id")["rows"]
        want = BLOBS + [bytes(range(255, -1, -1))]
        self.assertEqual(rows, [[v, "blob", v.hex().upper()] for v in want])
        self.assertEqual(self.n1.get_row(self.db, table, "100")["values"]["b"], bytes(range(255, -1, -1)))

    def test_an_infinity_sql_stores_reads_back_as_the_float(self):
        """1e999 is +Inf to SQLite; it reads back as the float, while an
        infinity sent as an argument is refused and stores nothing."""
        self.n2.sql_exec(self.db, "INSERT INTO vals (id, f) VALUES (1, 1e999), (2, -1e999)")
        rows = self.n1.sql_query(self.db, "SELECT f, typeof(f) FROM vals ORDER BY id")["rows"]
        self.assertEqual(rows, [[math.inf, "real"], [-math.inf, "real"]])
        with self.assertRaises(APIError) as ctx:
            self.n2.sql_exec(self.db, "INSERT INTO vals (id, f) VALUES (?, ?)", 3, math.inf)
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(self.n1.sql_query(self.db, "SELECT count(*) FROM vals")["rows"], [[2]])


class TestVaultIntegrity(unittest.TestCase):
    def test_a_secret_put_through_one_node_reads_exactly_through_the_other(self):
        n1, n2 = nodes()
        secrets = {"api_key": "sk-" + "x" * 64, "note": "pässwörd 🔐 \x00 \"quoted\" \\", "empty": ""}
        cred = n1.vault_create_credential(unique("py-integrity"), url="https://example.test", data=secrets)
        self.assertEqual(n2.vault_get_secrets(cred["public_id"]), secrets)

        rotated = {"api_key": "sk-rotated-日本", "refresh": "r" * 512}
        n2.vault_update_secrets(cred["public_id"], rotated)
        self.assertEqual(n1.vault_get_secrets(cred["public_id"]), rotated)
        self.assertEqual(n2.vault_get_secrets(cred["public_id"]), rotated)

        n1.vault_delete_credential(cred["public_id"])
        for client in (n1, n2):
            with self.assertRaises(APIError) as ctx:
                client.vault_get_secrets(cred["public_id"])
            self.assertEqual(ctx.exception.status_code, 404)


SETTING = "core.supervise.route_around_for"


def wait_running(client: LocalitasClient, key: str, want) -> dict:
    deadline = time.monotonic() + FOLLOW_DEADLINE
    while True:
        got = client.cluster_setting(key)
        if got["running"] == want or time.monotonic() > deadline:
            return got
        time.sleep(0.1)


class TestClusterSettingsIntegrity(unittest.TestCase):
    def setUp(self):
        self.n1, self.n2 = nodes()

    def test_both_nodes_declare_the_same_keys(self):
        keys = [sorted(s["key"] for s in c.cluster_settings()) for c in (self.n1, self.n2)]
        self.assertEqual(keys[0], keys[1])
        self.assertIn(SETTING, keys[0])

    def test_a_setting_set_through_one_node_is_run_by_both_and_reset_through_the_other(self):
        before = self.n2.cluster_setting(SETTING)
        self.assertFalse(before["set"], before)
        self.addCleanup(self.n1.reset_cluster_setting, SETTING)

        answer = self.n1.set_cluster_setting(SETTING, "45s")
        self.assertEqual((answer["set"], answer["value"]), (True, "45s"))
        for client in (self.n1, self.n2):
            got = wait_running(client, SETTING, "45s")
            self.assertEqual((got["set"], got["value"], got["running"]), (True, "45s", "45s"), client.base_url)
            self.assertEqual(got["updated_by_email"], "alice@test.local")

        reset = self.n2.reset_cluster_setting(SETTING)
        self.assertFalse(reset["set"])
        for client in (self.n1, self.n2):
            got = wait_running(client, SETTING, before["running"])
            self.assertEqual((got["set"], got["running"]), (False, before["running"]), client.base_url)

    def test_a_value_its_type_refuses_changes_nothing(self):
        with self.assertRaises(APIError) as ctx:
            self.n1.set_cluster_setting(SETTING, "10ms")
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertFalse(self.n2.cluster_setting(SETTING)["set"])

    def test_an_unset_key_reports_the_value_the_node_runs(self):
        """An unset core.supervise.check_interval runs 10s, and that is what
        /api/cluster/settings answers as running, never the raw zero field."""
        got = self.n1.cluster_setting("core.supervise.check_interval")
        self.assertFalse(got["set"])
        self.assertEqual(got["running"], "10s")


def app_server(name: str) -> ThreadingHTTPServer:
    """An app answering health.json, as an announced app does."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/health.json":
                self.send_response(404)
                self.end_headers()
                return
            body = json.dumps({"name": name}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class TestSupervisionIntegrity(unittest.TestCase):
    def test_an_app_announced_on_node_2_is_listed_ready_through_both_nodes(self):
        n1, n2 = nodes()
        name = unique("py-integrity-app").replace("_", "-")
        server = app_server(name)
        self.addCleanup(server.shutdown)
        announcement = n2.announce(server.server_address[1])
        self.addCleanup(announcement.withdraw)
        deadline = time.monotonic() + 15
        while announcement.name != name:
            self.assertLess(time.monotonic(), deadline, "the app was not registered")
            time.sleep(0.1)

        node2 = next(s["node_id"] for s in n2.supervision() if any(i["app"] == name for i in s["instances"]))
        for client in (n1, n2):
            deadline = time.monotonic() + 15
            while True:
                status = client.supervision()
                self.assertEqual([s for s in status if s.get("error")], [], client.base_url)
                held = [i for s in status if s["node_id"] == node2 for i in s["instances"] if i["app"] == name]
                if held and held[0]["ready"]:
                    break
                self.assertLess(time.monotonic(), deadline, f"{client.base_url} never listed {name} ready: {status}")
                time.sleep(0.2)
            self.assertEqual(held[0]["node_id"], node2)

        announcement.withdraw()
        for client in (n1, n2):
            listed = [i for s in client.supervision() for i in s["instances"] if i["app"] == name]
            self.assertEqual(listed, [], client.base_url)


@dataclass(frozen=True)
class JobResult:
    scanned: int
    big: int
    label: str
    ratio: float


JOB_RESULT = JobResult(scanned=3, big=2**53 + 1, label="日本語 😀", ratio=0.1)


class TestAutomationIntegrity(unittest.TestCase):
    def test_a_run_finished_through_run_async_is_waited_for_through_the_other_node(self):
        n1, n2 = nodes()
        calls: list[dict[str, str]] = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                calls.append({k: self.headers.get(k, "") for k in ("Localitas-Automation-Run-ID", "Idempotency-Key")})
                accepted = n1.automation().run_async(self.headers, lambda: asdict(JOB_RESULT))
                self.send_response(202 if accepted else 400)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer((lan_address(), 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        host, port = server.server_address

        name = unique("py_integrity_job")
        auto = n1.automation().create(CreateAutomationRequest(
            name=name, trigger_type="manual", is_enabled=True,
            dag_config=DAGConfig(dag_id=name, name=name, nodes=[http_node("work", "any_node", HTTPSettings(
                url=f"http://{host}:{port}/work", method="POST", max_retries=0, timeout_ms=5000))]),
        ))
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")

        run = n1.automation().trigger(auto["id"])
        done = n2.automation().wait_for_run(run["id"], timeout=30)
        self.assertEqual(done["status"], "completed", done.get("error"))
        self.assertEqual(JobResult(**done["result"]), JOB_RESULT)
        self.assertEqual(len(calls), 1, calls)
        self.assertEqual(calls[0]["Localitas-Automation-Run-ID"], run["id"])
        self.assertNotEqual(calls[0]["Idempotency-Key"], "")
        self.assertEqual(n1.automation().get_run(run["id"])["result"], asdict(JOB_RESULT))

    def test_an_automation_is_created_paused_unless_enabled(self):
        """As every SDK and Airflow (is_paused_upon_creation): one created
        without is_enabled is disabled on both nodes."""
        n1, n2 = nodes()
        name = unique("py_integrity_paused")
        auto = n1.automation().create(CreateAutomationRequest(
            name=name, trigger_type="manual",
            dag_config=DAGConfig(dag_id=name, name=name, nodes=[http_node("work", "any_node", HTTPSettings(
                url="http://192.0.2.1/work", method="POST", max_retries=0, timeout_ms=1000))]),
        ))
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")
        self.assertFalse(auto["is_enabled"])
        self.assertFalse(n2._do("GET", f"/apps/automation/api/automations/{auto['id']}")["is_enabled"])


class TestPubSubIntegrity(unittest.TestCase):
    def setUp(self):
        self.n1, self.n2 = nodes()
        self.cache = unique("py_integrity_ps")
        self.n1.create_cache(self.cache)
        self.addCleanup(self.n2.delete_cache, self.cache)
        self.channels = [c.cache(self.cache).pubsub("orders") for c in (self.n1, self.n2)]
        # A group starts after the channel's newest message: made first, it
        # is handed every message published below.
        self.channels[1].create_group("workers")
        self.published = []
        for n in range(20):
            value = json.dumps({"n": n, "text": f"order {n} 😀"})
            self.published.append((self.channels[n % 2].publish(value), value))

    def test_messages_published_through_both_nodes_are_numbered_in_order(self):
        seqs = [seq for seq, _ in self.published]
        self.assertEqual(seqs, sorted(seqs))
        self.assertEqual(len(set(seqs)), len(seqs))
        for channel in self.channels:
            self.assertEqual(channel.last_seq(), seqs[-1])

    def test_one_consumer_reading_through_both_nodes_reads_each_message_once_in_order(self):
        read = []
        for turn in range(4):
            batch = self.channels[(turn + 1) % 2].read("reader", count=6)
            read.extend((m["seq"], m["value"]) for m in batch)
        self.assertEqual(read, self.published)
        for channel in self.channels:
            self.assertEqual(channel.read("reader", count=50), [])

    def test_a_group_claimed_through_both_nodes_hands_each_message_out_once(self):
        claimed = []
        for turn in range(len(self.published)):
            msg = self.channels[turn % 2].claim("workers", f"w{turn % 2}")
            self.assertIsNotNone(msg, f"claim {turn} found nothing")
            claimed.append((msg["seq"], msg["value"]))
            self.channels[(turn + 1) % 2].ack("workers", msg["seq"])
        self.assertEqual(claimed, self.published)
        for channel in self.channels:
            self.assertIsNone(channel.claim("workers", "late"))


if __name__ == "__main__":
    unittest.main()
