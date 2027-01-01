"""Localitas Python SDK — mirrors the Go client at /client/client.go."""

import base64
import email.utils
import hashlib
import hmac
import json
import math
import os
import re
import threading
import time
import urllib.parse
from collections.abc import Mapping
from datetime import datetime, timezone
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from .scope import APP_ID_VAR, parse_bearer_token, token_from_auth_header

if TYPE_CHECKING:
    from .automation import CreateAutomationRequest
    from .dbapi import Connection

# Header the platform sets on automation-triggered HTTP calls; carries the run
# ID a handler publishes its async result back to (see AutomationClient.run_async).
AUTOMATION_RUN_ID_HEADER = "Localitas-Automation-Run-ID"

# The close code of a socket core closed because the session or token it was
# opened with has ended (signed out, revoked, its person disabled): sign in
# again rather than connect again.
CLOSE_SIGNED_OUT = 4401

# How close to its expiry a client refreshes the identity token it acts with.
_REFRESH_BEFORE_SECONDS = 60

# The phases of a node's lifecycle wait_ready can wait for: every shard has a
# leader; core serves its own calls (users still get 503); every route serves.
PHASE_RAFT_READY = "raft_ready"
PHASE_SERVING = "serving"
PHASE_READY = "ready"

# How long core holds one readiness question before answering that the node
# is not there yet: under core's shortest HTTP write timeout (30 s), which
# would cut a longer one.
_READY_POLL_TIMEOUT = 25
# How long core holds one wait for a run before answering that it has not
# finished, under the same write timeout.
_RUN_WAIT_HOLD = 25
# How long core holds one wait for a setting before answering that its node
# does not run the value yet, under core's 30 s write timeout.
_SETTING_WAIT_HOLD = 25
_REDIAL_FIRST = 0.1
_REDIAL_MAX = 5.0
# How long to wait before asking a ready node again that answered 503
# without saying how long.
_DEFAULT_RETRY_AFTER = 1.0


def _now() -> float:
    return time.time()


def _json_int(literal: str):
    """A JSON integer literal as Python reads it, but "-0": core (Go) writes
    a float -0.0 so, which int() reads as 0, losing its sign. No integer is
    written "-0"."""
    return -0.0 if literal == "-0" else int(literal)


def _json_loads(text: str) -> Any:
    """Core's JSON answer, every number as exact as core wrote it."""
    return json.loads(text, parse_int=_json_int)


# The reals JSON has no number for, as the data API names them.
_NON_FINITE = {"Infinity": math.inf, "-Infinity": -math.inf, "NaN": math.nan}


def _sql_value(value: Any) -> Any:
    """A value as the data API writes it, as Python holds it. A number with
    a point is a float and one without an int, so the JSON reads so already;
    a blob, {"base64": ...}, is its bytes, and a real JSON has no number
    for, {"real": "Infinity"}, the float."""
    if isinstance(value, dict):
        if value.keys() == {"base64"}:
            return base64.b64decode(value["base64"], validate=True)
        if value.keys() == {"real"}:
            return _NON_FINITE[value["real"]]
    return value


def _sql_row(values: dict) -> dict:
    """A row's values by column name, each as Python holds it."""
    return {k: _sql_value(v) for k, v in values.items()}


def _with_sql_values(row: Any) -> Any:
    """A row the data API answers ({"values": {...}}) with its values as
    Python holds them."""
    if isinstance(row, dict) and isinstance(row.get("values"), dict):
        row = {**row, "values": _sql_row(row["values"])}
    return row


def _json_default(value: Any) -> Any:
    """What json.dumps cannot write: bytes are a blob, {"base64": ...}, as
    the data API binds and answers one."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"base64": base64.b64encode(bytes(value)).decode("ascii")}
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


# How a process learns where core is and which token it acts with: core
# gives an app it starts (a container, a FaaS function) CORE_URL and
# LOCALITAS_API_TOKEN, and writes the same variables, with its loopback URL,
# to core.env in its home for the other processes of its machine (an app
# launchd runs, a tool). Each is read from the environment first, from the
# home's file second; the Go and Node SDKs read them the same way.
CORE_URL_VAR = "CORE_URL"
TOKEN_VAR = "LOCALITAS_API_TOKEN"
HOME_VAR = "LOCALITAS_HOME"
CORE_ENV_FILE = "core.env"

_NO_CORE_URL = (
    "CORE_URL is not set: core sets it for every app it starts and writes it to core.env in its home "
    "($LOCALITAS_HOME, else ~/.localitas) for the other processes of its machine; outside core pass the URL "
    "to the constructor"
)


def core_home() -> str:
    """The home of the core this process belongs to: $LOCALITAS_HOME, else
    ~/.localitas."""
    return os.environ.get(HOME_VAR) or str(Path.home() / ".localitas")


def _core_settings() -> tuple[str, str, str, str]:
    """(url, token, where the URL came from, the home's core.env path): each
    variable from the environment when set, else from the home's core.env."""
    url = os.environ.get(CORE_URL_VAR, "").strip()
    token = os.environ.get(TOKEN_VAR, "").strip()
    path = os.path.join(core_home(), CORE_ENV_FILE)
    source = "environment"
    if not url or not token:
        try:
            lines = Path(path).read_text().splitlines()
        except OSError:
            lines = []
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = (part.strip() for part in line.split("=", 1))
            if key == CORE_URL_VAR and not url:
                url, source = value, path
            elif key == TOKEN_VAR and not token:
                token = value
    return url, token, source, path


def core_url_from_env() -> str:
    """Core's base URL: CORE_URL, else the one in the home's core.env.
    Raises ConfigError, naming the variable and the file, when there is none
    or it is not an absolute http(s) URL."""
    url, _, source, path = _core_settings()
    if not url:
        raise ConfigError(f"{_NO_CORE_URL} ({path} has none)")
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ConfigError(f"CORE_URL {url!r} (from the {source}) is not an absolute http(s) URL")
    return url.rstrip("/")


def websocket_url(base_url: str, path: str) -> str:
    """The WebSocket URL of ``path`` on core at ``base_url``: ws for an http
    URL, wss for an https one. Raises ConfigError for an empty or non-http(s)
    base URL."""
    if not base_url:
        raise ConfigError(_NO_CORE_URL)
    parts = urllib.parse.urlsplit(base_url)
    scheme = {"http": "ws", "https": "wss"}.get(parts.scheme)
    if not scheme or not parts.netloc:
        raise ConfigError(f"core URL {base_url!r} is not an absolute http(s) URL")
    return urllib.parse.urlunsplit((scheme, parts.netloc, parts.path.rstrip("/") + path, "", ""))


def default_token() -> str:
    """The API token LocalitasClient.default() uses: LOCALITAS_API_TOKEN,
    else the one in the home's core.env; empty string if neither has one."""
    return _core_settings()[1]


class ConfigError(Exception):
    """The SDK lacks a setting it needs to reach core, such as CORE_URL."""


class APIError(Exception):
    def __init__(self, method: str, path: str, status_code: int, body: str, retry_after: float = 0.0):
        self.method = method
        self.path = path
        self.status_code = status_code
        self.body = body
        # How long core said to wait before asking again (its Retry-After),
        # in seconds; 0 when it said nothing.
        self.retry_after = retry_after
        super().__init__(f"{method} {path}: {status_code} {body}")


def _retry_after(header: Optional[str], now: Optional[datetime] = None) -> float:
    """A Retry-After header (RFC 9110 10.2.3), delay-seconds or an HTTP
    date, as the seconds until it from now: 0 for none, a date past, or a
    value that is neither."""
    header = (header or "").strip()
    if not header:
        return 0.0
    if re.fullmatch(r"-?\d+", header):
        return float(max(int(header), 0))
    try:
        at = email.utils.parsedate_to_datetime(header)
    except (TypeError, ValueError, IndexError):
        return 0.0
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return max((at - (now or datetime.now(timezone.utc))).total_seconds(), 0.0)


class TransportError(URLError):
    """A call core gave no answer to: the connection was refused or dropped,
    or the answer did not come in time. It names the call and the node it
    went to, as Go's *url.Error does; ``reason`` is the error underneath. A
    write that ends so may have been applied, unless the connection was
    refused: it is not sent again."""

    def __init__(self, method: str, url: str, reason: BaseException):
        super().__init__(reason)
        self.method = method
        self.url = url

    def __str__(self) -> str:
        return f"{self.method} {self.url}: {self.reason}"


def _copy_stream(src: Any, dest: Any, chunk: int = 1 << 20) -> int:
    """Copy src to dest a chunk at a time and answer the bytes copied."""
    written = 0
    while True:
        b = src.read(chunk)
        if not b:
            return written
        dest.write(b)
        written += len(b)


def _transport_error(method: str, url: str, e: BaseException) -> TransportError:
    """e, a call that got no HTTP answer, as the TransportError naming it."""
    if isinstance(e, URLError) and isinstance(e.reason, BaseException):
        e = e.reason
    return TransportError(method, url, e)


class InvalidCacheKeyError(ValueError):
    """A cache key refused before it is sent: "." and ".." are a URL's dot
    segments, which clients and servers resolve away (RFC 3986 §5.2.4), so a
    request for them reaches another key. Core answers 400 for them; Google
    Cloud Storage forbids the object names "." and ".." alike."""


class NotTextError(ValueError):
    """A value refused before it is sent: a store of text (a vault secret, a
    cache value) was given bytes, or a str holding a lone surrogate, which
    is no Unicode text and would read back as U+FFFD. Core answers 400 for
    one that arrives. Keep bytes as text: base64 or hex them."""


def _cache_key(key: str) -> str:
    """key escaped for a cache path, or InvalidCacheKeyError for "." and ".."."""
    if key in (".", ".."):
        raise InvalidCacheKeyError(f'a cache key cannot be "." or "..": {key!r}')
    return _esc(key)


def _text(what: str, value):
    """value, or NotTextError when it is bytes or a str that is not text."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        raise NotTextError(f"{what} is bytes, not text: base64 or hex them")
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise NotTextError(f"{what} holds a lone surrogate, not text") from None
    return value


def _texts(what: str, value) -> None:
    """NotTextError unless every string in value (a JSON body: dicts, lists,
    their keys and their items) is text."""
    if isinstance(value, dict):
        for k, v in value.items():
            _texts(what, k)
            _texts(what, v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _texts(what, v)
    else:
        _text(what, value)


def _credential_text(name, url, data) -> None:
    """NotTextError unless the credential's name, URL and secrets are text:
    vault secrets are text, as HashiCorp Vault's KV values are JSON strings."""
    _text("the credential's name", name)
    _text("the credential's URL", url)
    for k, v in (data or {}).items():
        _text("a secret's key", k)
        _text(f"the secret {k!r}", v)


def is_refused(err) -> bool:
    """Whether err is core refusing the request (a 4xx other than 408 and
    429): asking again will be refused again, so a caller stops and says why
    instead of retrying."""
    return isinstance(err, APIError) and 400 <= err.status_code < 500 and err.status_code not in (408, 429)


class LocalitasClient:
    """Client for the Localitas platform HTTP API.

    Usage:
        client = LocalitasClient.default()
        databases = client.list_databases()
    """

    def __init__(self, base_url: str, token: str = ""):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.idempotency_key = ""

    @classmethod
    def default(cls) -> "LocalitasClient":
        """The client of an app: core's URL (CORE_URL) and the app's token
        (LOCALITAS_API_TOKEN), each from the environment core gives an app it
        starts, else from the core.env core writes in its home for the other
        processes of its machine. Raises ConfigError naming the variable and
        the file when one is missing or malformed."""
        url = core_url_from_env()
        _, token, _, path = _core_settings()
        if not token:
            raise ConfigError(
                f"LOCALITAS_API_TOKEN is not set: core sets it for every app it starts and writes it to {path} "
                "for the other processes of its machine; outside core pass the token to the constructor"
            )
        return cls(url, token)

    def with_token(self, token: str) -> "LocalitasClient":
        return LocalitasClient(self.base_url, token)

    def with_idempotency_key(self, key: str) -> "LocalitasClient":
        """This client with its writes (every call but GET and HEAD) sent
        with key as their Idempotency-Key: core applies each at most once,
        answering the same write sent again with its first answer
        (Idempotent-Replayed: true), 409 while the first still runs and 422
        for the key with another write; a key is kept for
        core.idempotency.ttl (24h). Use one key per write, and the same key
        for every attempt of it::

            keyed = client.with_idempotency_key(str(uuid.uuid4()))
            keyed.sql_exec(db, "INSERT INTO orders (id) VALUES (?)", 42)
            # on a failure that may have applied, send it again through keyed

        Uploads (tus) resume by offset and carry none."""
        keyed = LocalitasClient(self.base_url, self.token)
        keyed.idempotency_key = key
        return keyed

    def _keyed(self, req: Request) -> None:
        """Sets this client's Idempotency-Key on req when req writes and
        names none."""
        if self.idempotency_key and req.get_method() not in ("GET", "HEAD") and not req.has_header("Idempotency-key"):
            req.add_header("Idempotency-Key", self.idempotency_key)

    def for_job(self, source) -> "LocalitasClient":
        """This client acting with the token core sent with a call (a request,
        or its headers) when the call is a job's, minted for its try: what the
        job's work does at core is what the roles give that job, for as long
        as the try runs. This client itself for any other call."""
        if isinstance(source, str) or not source:
            return self
        try:
            headers = source.headers
        except AttributeError:
            headers = source
        token = token_from_auth_header(_header(headers, "Authorization"))
        if not token:
            return self
        try:
            claims = parse_bearer_token(token)
        except ValueError:
            return self
        if not claims.get("try"):
            return self
        return self.with_token(token)

    def _url(self, path: str) -> str:
        if not self.base_url:
            raise ConfigError(_NO_CORE_URL)
        return self.base_url + path

    def _bearer(self) -> str:
        """The token to send. An identity token within a minute of its expiry
        is first refreshed with core (POST /api/auth/identity/refresh), up to
        the max claim core fixed when it minted it; if the refresh fails the
        current token is sent and core decides."""
        from .scope import unverified_claims

        claims = unverified_claims(self.token) if self.token else {}
        exp, limit = int(claims.get("exp") or 0), int(claims.get("max") or 0)
        if exp and limit > exp and exp - _now() < _REFRESH_BEFORE_SECONDS:
            req = Request(self._url("/api/auth/identity/refresh"), data=b"", method="POST")
            req.add_header("Authorization", f"Bearer {self.token}")
            try:
                with urlopen(req, timeout=10) as resp:
                    refreshed = json.loads(resp.read().decode()).get("token")
                if refreshed:
                    self.token = refreshed
            except (HTTPError, OSError, ValueError):
                pass
        return self.token

    def identity_for_user(self, user_id: str, permission: str = "read", ttl_seconds: int = 300) -> str:
        """Ask core for a short-lived identity token for an existing user, so
        the app's background work can act as that user. Only core's system
        token may ask; core grants at most write, never more than the user's
        own permission, caps the lifetime at 15 minutes and audit-logs it."""
        resp = self._do("POST", "/api/auth/identity/for-user", {"user_id": user_id, "permission": permission, "ttl_seconds": ttl_seconds})
        return resp.get("token", "")

    # ── Databases ──────────────────────────────────────────────

    def list_databases(self) -> list[dict]:
        return self._do("GET", "/apps/data/api/databases")

    def create_database(self, name: str, system: bool = False) -> dict:
        if system:
            return self._do("POST", "/apps/data/api/system-dbs", {"name": name})
        return self._do("POST", "/apps/data/api/databases", {"name": name})

    def get_database(self, db_id: str) -> dict:
        return self._do("GET", f"/apps/data/api/databases/{_esc(db_id)}")

    def delete_database(self, db_id: str) -> None:
        self._do("DELETE", f"/apps/data/api/databases/{_esc(db_id)}")

    def export_database(self, db_id: str, dest: Any, timeout: float = 3600) -> int:
        """Write database db_id, whole, as a SQLite file to dest: a path,
        written beside its name and renamed once whole, or a binary file
        object. One point in time, the person's tables without Localitas's
        own (its replication tables and search index), which any sqlite3
        opens. Returns the bytes written. A system database is refused
        (403), as is an export the node has no room to copy (507)."""
        path = f"/apps/data/api/databases/{_esc(db_id)}/export"
        url = self._url(path)
        req = Request(url, method="GET")
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        try:
            with urlopen(req, timeout=timeout) as resp:
                if isinstance(dest, (str, os.PathLike)):
                    final = Path(dest)
                    part = final.with_name(f".{final.name}.part")
                    with open(part, "wb") as out:
                        written = _copy_stream(resp, out)
                    os.replace(part, final)
                    return written
                return _copy_stream(resp, dest)
        except HTTPError as e:
            raise APIError("GET", path, e.code, e.read().decode()) from None
        except (HTTPException, URLError, ConnectionError, TimeoutError) as e:
            raise _transport_error("GET", url, e) from e

    def import_database(self, name: str, src: Any, timeout: float = 3600) -> dict:
        """Make a new database named name ("" for the server's default) from
        a SQLite file: src is a path, bytes or a binary file object. Its
        tables, rows and rowids, sequences, indexes, views, triggers and
        pragmas come in; nothing is kept unless all of it is. A file that is
        not SQLite, is in WAL mode, damaged, a node's own copy or holds
        virtual tables is refused (400); one past
        core.apps.data.import_max_bytes is 413; no room on the node is 507."""
        path = "/apps/data/api/databases/import"
        if name:
            path += "?name=" + urllib.parse.quote(name, safe="")
        url = self._url(path)
        opened = None
        if isinstance(src, (str, os.PathLike)):
            opened = open(src, "rb")
            body, size = opened, os.fstat(opened.fileno()).st_size
        elif isinstance(src, (bytes, bytearray, memoryview)):
            body, size = bytes(src), len(src)
        else:
            body, size = src, None
        req = Request(url, data=body, method="POST")
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        req.add_header("Content-Type", "application/vnd.sqlite3")
        if size is not None:
            req.add_header("Content-Length", str(size))
        self._keyed(req)
        try:
            with urlopen(req, timeout=timeout) as resp:
                return _json_loads(resp.read().decode())
        except HTTPError as e:
            raise APIError("POST", path, e.code, e.read().decode()) from None
        except (OSError, HTTPException) as e:
            raise _transport_error("POST", url, e) from e
        finally:
            if opened is not None:
                opened.close()

    # ── Migrations ─────────────────────────────────────────────

    def list_migrations(self, db_id: str) -> list[dict]:
        return self._do("GET", f"/apps/data/api/databases/{_esc(db_id)}/migrations")

    def apply_migration(self, db_id: str, version: str, description: str, up_sql: str, down_sql: str = "") -> dict:
        return self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/migrations", {
            "version": version, "description": description, "up_sql": up_sql, "down_sql": down_sql,
        })

    def rollback_database_migration(self, db_id: str, migration_id: str) -> dict:
        """Run migration migration_id's down SQL (its "id" as apply_migration
        answered it) in one replicated transaction and record it rolled
        back. One already rolled back answers its record and runs nothing;
        one with no down SQL is a 409. Applying its version again runs its
        up SQL again, under the same ID."""
        return self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/migrations/{_esc(migration_id)}/rollback")

    # ── Tables & Rows ──────────────────────────────────────────

    def list_tables(self, db_id: str) -> list[dict]:
        return self._do("GET", f"/apps/data/api/databases/{_esc(db_id)}/tables")

    # A row's values, and SQL's arguments and answers, are as Python holds
    # them: int, float, str, bytes (a BLOB), None. Core writes each by its
    # storage class (a REAL always with a point, a BLOB {"base64": ...}).

    def insert_row(self, db_id: str, table_id: str, values: dict) -> dict:
        return _with_sql_values(self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/tables/{_esc(table_id)}/rows", {"values": values}))

    def update_row(self, db_id: str, table_id: str, row_id: str, values: dict) -> None:
        self._do("PUT", f"/apps/data/api/databases/{_esc(db_id)}/tables/{_esc(table_id)}/rows/{_esc(row_id)}", {"values": values})

    def delete_row(self, db_id: str, table_id: str, row_id: str) -> None:
        self._do("DELETE", f"/apps/data/api/databases/{_esc(db_id)}/tables/{_esc(table_id)}/rows/{_esc(row_id)}")

    def list_rows(self, db_id: str, table_id: str, limit: int = 100, offset: int = 0) -> list[dict]:
        rows = self._do("GET", f"/apps/data/api/databases/{_esc(db_id)}/tables/{_esc(table_id)}/rows?limit={limit}&offset={offset}")
        return [_with_sql_values(row) for row in rows or []]

    def get_row(self, db_id: str, table_id: str, row_id: str) -> dict:
        return _with_sql_values(self._do("GET", f"/apps/data/api/databases/{_esc(db_id)}/tables/{_esc(table_id)}/rows/{_esc(row_id)}"))

    # ── Raw SQL ────────────────────────────────────────────────

    def sql_exec(self, db_id: str, sql: str, *args) -> dict:
        return self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/exec", {"sql": sql, "args": list(args)})

    def sql_query(self, db_id: str, sql: str, *args, max_staleness: Optional[float] = None) -> dict:
        """A read: {"columns", "types" (each column's declared type), "rows"},
        each value as Python holds it. max_staleness, in seconds, lets the
        node reached answer from its own copy when that copy was confirmed
        current within it, with no leader to ask; past it the read is a 503
        to try again. None or 0: a linearizable read."""
        body = {"sql": sql, "args": list(args)}
        if max_staleness:
            body["max_staleness"] = f"{int(round(max_staleness * 1000))}ms"
        result = self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/query", body)
        if isinstance(result, dict) and isinstance(result.get("rows"), list):
            result["rows"] = [[_sql_value(v) for v in row] for row in result["rows"]]
        return result

    def sql_transaction(self, db_id: str, statements: list[dict], unless_exists: dict | None = None) -> dict:
        """Apply statements ({"sql", "args"}) as one atomic transaction.

        ``unless_exists`` ({"sql", "args"}) makes it conditional: core runs
        that read-only query inside the replicated transaction, on the state
        every node holds at its place in the log, and applies nothing when it
        returns a row. The result then has ``"skipped": True`` — a success,
        not an error — so of writers racing on one condition exactly one
        applies. Core refuses a query that is not one read-only SELECT, WITH
        or VALUES statement."""
        body = {"statements": statements}
        if unless_exists is not None:
            body["unless_exists"] = unless_exists
        return self._do("POST", f"/apps/data/api/databases/{_esc(db_id)}/exec", body)

    # ── Search ─────────────────────────────────────────────────

    def search_fts(self, query: str, limit: int = 100, database_id: str = "") -> dict:
        path = f"/apps/data/api/search?q={_esc(query)}&limit={limit}"
        if database_id:
            path += f"&database_id={_esc(database_id)}"
        return self._do("GET", path)

    def announce(self, port: int) -> "Announcement":
        """Register the app listening on port with core, so core proxies to it
        and runs its jobs. The app tells core only where it is (this host,
        port); core reads the rest from its health.json,
        cron.json, events.json and public-paths.json. Returns at once and, in a
        background thread, waits until core is ready (wait_ready) and
        registers the app once, since core reads the app while registering
        it: call it before serving. A registration core answers 503 (not
        ready: it restarted) waits again; one it answers 502 (the app does
        not answer yet) is asked again after a bounded backoff; any other
        failure is logged at ERROR and not tried again. Call withdraw() on
        shutdown.

        In a container it does nothing: core registers app containers itself
        when Docker reports them healthy, and only core knows the port it
        published."""
        return Announcement(self, port)

    def wait_ready(self, phase: str = PHASE_READY, stop: "Optional[threading.Event]" = None) -> bool:
        """Wait until the node this client talks to is at phase (PHASE_READY,
        PHASE_SERVING or PHASE_RAFT_READY) with every hook of it finished.
        Asks core's readiness endpoint, a long poll core answers at the
        transition itself, and asks again when core answers that the node is
        not there yet: the poll's timeout passed, or the node drains (its
        next boot follows). Returns True once ready, False once stop is set
        (a poll in flight ends first, within core's hold). Any other
        failure, a fault no waiting mends, is raised."""
        return self._wait_ready(phase, stop)[0]

    def _wait_ready(self, phase: str, stop: "Optional[threading.Event]") -> tuple[bool, bool]:
        """wait_ready, and whether the node was not at phase when first
        asked."""
        stop = stop or threading.Event()
        redial = _REDIAL_FIRST
        waited = False
        while not stop.is_set():
            try:
                ready, phase_now, retry_after = self._ask_ready(phase)
            except OSError as e:
                if not _core_down(e):
                    raise
                # Core's process is not running or not yet listening: the one
                # case with no event to wait on, so dial again after a
                # bounded backoff.
                if stop.wait(redial):
                    return False, True
                redial = min(2 * redial, _REDIAL_MAX)
                waited = True
                continue
            redial = _REDIAL_FIRST
            if ready:
                return True, waited
            waited = True
            # A draining node answers at once until its HTTP stops; core says
            # when to ask again.
            if phase_now in ("draining", "stopped") and stop.wait(retry_after):
                return False, True
        return False, True

    def _wait_to_ask_again(self, err: Optional[BaseException], stop: "Optional[threading.Event]") -> bool:
        """After a call failed with err because core could not take it
        (_not_ready), wait until it may be asked again: until the node is
        ready (wait_ready), and, when it was ready already, for the
        Retry-After of its 503 (its store could not take the call now: no
        leader, a shard moving). Asking such a node again at once is refused
        again, as fast as it can answer. False once stop is set."""
        stop = stop or threading.Event()
        ready, waited = self._wait_ready(PHASE_READY, stop)
        if not ready or waited:
            return ready
        if not isinstance(err, APIError) or err.status_code != 503:
            return True
        return not stop.wait(err.retry_after if err.retry_after > 0 else _DEFAULT_RETRY_AFTER)

    def _ask_ready(self, phase: str) -> tuple[bool, str, float]:
        """Ask core's readiness endpoint once, held up to _READY_POLL_TIMEOUT:
        whether the node is ready, its phase now, and core's Retry-After."""
        query = urllib.parse.urlencode({"phase": phase, "timeout": f"{_READY_POLL_TIMEOUT}s"})
        path = f"/api/system/ready?{query}"
        url = self._url(path)
        try:
            with urlopen(Request(url), timeout=_READY_POLL_TIMEOUT + 30) as resp:
                status, body, headers = resp.status, resp.read().decode(), resp.headers
        except HTTPError as e:
            status, body, headers = e.code, e.read().decode(), e.headers
            if status != 503:
                raise APIError("GET", path, status, body) from None
        except (OSError, HTTPException) as e:
            raise _transport_error("GET", url, e) from e
        try:
            answer = json.loads(body)
        except ValueError:
            answer = None
        if not isinstance(answer, dict) or answer.get("ready") is not (status == 200):
            raise APIError("GET", path, status, f"not core's readiness answer: {body}")
        try:
            retry_after = max(0.0, float(headers.get("Retry-After", "1")))
        except ValueError:
            retry_after = 1.0
        return answer["ready"], answer.get("phase", ""), retry_after

    # ── Permissions ────────────────────────────────────────────

    def claim_resource(self, app: str, resource_type: str, resource_id: str) -> None:
        """Make the calling user the owner of an unowned resource (or one it already owns)."""
        self._do("POST", "/api/permissions/set-owner", {
            "app": app, "resource_type": resource_type, "resource_id": resource_id,
        })

    def check_permission(self, app: str, resource_type: str, resource_id: str) -> str:
        """The calling user's permission on a resource ("" for none)."""
        result = self._do("POST", "/api/permissions/check", {
            "app": app, "resource_type": resource_type, "resource_id": resource_id,
        })
        return result.get("permission", "")

    # The *_as_user methods let an app backend, holding the node's system
    # token, act for the user making the request. Core admits them from that
    # token alone: a person's token, an admin's too, is refused with 403.

    def set_resource_owner_as_user(self, user_id: str, app: str, resource_type: str, resource_id: str) -> None:
        self._do("POST", f"/api/permissions/users/{_esc(user_id)}/set-owner", {
            "app": app, "resource_type": resource_type, "resource_id": resource_id,
        })

    def check_permission_as_user(self, user_id: str, app: str, resource_type: str, resource_id: str) -> str:
        result = self._do("POST", f"/api/permissions/users/{_esc(user_id)}/check", {
            "app": app, "resource_type": resource_type, "resource_id": resource_id,
        })
        return result.get("permission", "")

    def delete_resource_permissions_as_user(self, user_id: str, app: str, resource_type: str, resource_id: str) -> None:
        path = f"/api/permissions/users/{_esc(user_id)}/resources/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}"
        self._do("DELETE", path)

    def list_resource_members(self, app: str, resource_type: str, resource_id: str) -> list[dict]:
        path = f"/api/permissions/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}/members"
        result = self._do("GET", path)
        return result.get("members", [])

    def add_resource_member(self, app: str, resource_type: str, resource_id: str, user_id: str = "", group_id: str = "", permission: str = "read") -> None:
        path = f"/api/permissions/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}/members"
        self._do("POST", path, {"user_id": user_id, "group_id": group_id, "permission": permission})

    def remove_resource_member(self, app: str, resource_type: str, resource_id: str, user_id: str = "", group_id: str = "") -> None:
        path = f"/api/permissions/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}/members"
        self._do("DELETE", path, {"user_id": user_id, "group_id": group_id})

    def get_resource_owner(self, app: str, resource_type: str, resource_id: str) -> str:
        path = f"/api/permissions/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}/owner"
        result = self._do("GET", path)
        return result.get("owner_id", "")

    def delete_resource_permissions(self, app: str, resource_type: str, resource_id: str) -> None:
        path = f"/api/permissions/{_esc(app)}/{_esc(resource_type)}/{_esc(resource_id)}"
        self._do("DELETE", path)

    def list_accessible_resources(self, app: str, resource_type: str) -> list[dict]:
        path = f"/api/permissions/accessible?app={_esc(app)}&resource_type={_esc(resource_type)}"
        result = self._do("GET", path)
        return result.get("resources", [])

    def get_user_group_ids(self, user_id: str) -> list[str]:
        path = f"/api/users/{_esc(user_id)}/groups"
        result = self._do("GET", path)
        return result.get("group_ids", [])

    def list_users(self) -> list[dict]:
        """The cluster's people: each {"id", "email", "name"}, and
        "disabled_at" (Unix seconds) for one an admin disabled."""
        result = self._do("GET", "/api/users")
        return result.get("users", [])

    def disable_user(self, user_id: str) -> dict:
        """Disable the person (admins only): they sign in through no door
        (their sessions end, their tokens are refused) and their
        automations do not run, until enable_user; recorded in the audit
        log. Raises core's 409 for yourself, the last enabled admin, no
        such person, or one disabled already."""
        return self._do("POST", f"/api/users/{_esc(user_id)}/disable")

    def enable_user(self, user_id: str) -> dict:
        """Enable a disabled person again (admins only): they sign in again
        and their automations that were on run again. Raises core's 409
        for no such person or one not disabled."""
        return self._do("POST", f"/api/users/{_esc(user_id)}/enable")

    def list_role_requests(self) -> dict:
        """What every app asks for in its roles.json, read from the apps now:
        {"requests": [{"app", "request", "role", "status"}], "problems": [...]},
        status pending, approved or changed. Admins only."""
        return self._do("GET", "/api/app-roles")

    def approve_role_request(self, app: str, name: str) -> dict:
        """Approve the role app asks for as name, as the app asks it now: it
        is saved as a role for that app alone, returned. Admins only."""
        return self._do("POST", f"/api/app-roles/{_esc(app)}/{_esc(name)}/approve")

    # ── Audit log ──────────────────────────────────────────────
    # What admins did to what people keep, and to people: each entry
    # {"id", "actor_id", "action", "app", "resource_type", "resource_id",
    #  "owner_id", "detail", "created_at"}, newest first; a page is
    # {"entries", "next"}, next the before of the page after.

    @staticmethod
    def _audit_query(actor_id: str = "", owner_id: str = "", app: str = "", resource_type: str = "",
                     resource_id: str = "", action: str = "", since: int = 0, before: str = "", limit: int = 0) -> str:
        params = {"actor_id": actor_id, "owner_id": owner_id, "app": app, "resource_type": resource_type,
                  "resource_id": resource_id, "action": action, "before": before}
        if since:
            params["since"] = str(since)
        if limit:
            params["limit"] = str(limit)
        q = "&".join(f"{k}={_esc(v)}" for k, v in sorted(params.items()) if v)
        return "?" + q if q else ""

    def audit_log(self, **filters) -> dict:
        """The cluster's audit log, narrowed by actor_id, owner_id, app,
        resource_type, resource_id, action, since (Unix seconds), before
        and limit. Admins only (core's 403 otherwise)."""
        return self._do("GET", "/api/audit" + self._audit_query(**filters))

    def my_audit(self, **filters) -> dict:
        """What was done to your things and to you, narrowed as audit_log
        (its owner_id is yours whatever you name)."""
        return self._do("GET", "/api/audit/mine" + self._audit_query(**filters))

    # ── Cluster settings ───────────────────────────────────────
    # A cluster setting is one value every node runs a key core declares
    # with, replicated through Raft; it wins over each node's
    # config-core.yaml until it is reset. Each key is answered as
    # {"key", "description", "set", "value", "updated_by",
    # "updated_by_email", "updated_at", "running"}, "value" and "running"
    # the JSON of the key's type.

    def cluster_settings(self) -> list[dict]:
        """Every key core declares, its setting and what this node runs."""
        return self._do("GET", "/api/cluster/settings").get("settings", [])

    def cluster_setting(self, key: str) -> dict:
        """One declared key; 404 for a key core does not declare."""
        return self._do("GET", f"/api/cluster/settings/{_esc(key)}")

    def set_cluster_setting(self, key: str, value: Any) -> dict:
        """Make value, the key's type as JSON, what every node runs key
        with. Admins only; an undeclared key or a value its type refuses is
        refused (400) and nothing changes."""
        return self._do("PUT", f"/api/cluster/settings/{_esc(key)}", {"value": value})

    def await_cluster_setting(self, key: str, running: Any, timeout: float = 60) -> dict:
        """Return key once the node answering runs it with running, the
        key's type as JSON, without polling: core's long poll answers as soon
        as the node applies a change that makes it run the value, or after
        core's hold that it does not, when it asks again. A set is answered
        once the cluster committed it; each node runs it once it applied it.
        The value is compared as the node runs it: "1h" is the "1h0m0s" it
        reports. An undeclared key (404) or a value the key refuses (400)
        raises core's APIError; a core that cannot answer yet is waited for
        as wait_for_run waits; the wait raises TimeoutError after timeout
        seconds."""
        deadline = time.monotonic() + timeout
        want = json.dumps(running, default=_json_default)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Timeout waiting for the node to run {key} {want}")
            hold = min(_SETTING_WAIT_HOLD, remaining)
            query = urllib.parse.urlencode({"running": want, "timeout": f"{hold:.3f}s"})
            try:
                answer = self._do("GET", f"/api/cluster/settings/{_esc(key)}?{query}", timeout=hold + 30)
            except (APIError, OSError) as e:
                if not _not_ready(e):
                    raise
                stop = threading.Event()
                timer = threading.Timer(remaining, stop.set)
                timer.start()
                try:
                    if not self._wait_to_ask_again(e, stop):
                        raise TimeoutError(f"Timeout waiting for the node to run {key} {want}") from None
                finally:
                    timer.cancel()
                continue
            if "reached" not in answer:
                raise RuntimeError(f"core answered no reached for {key}: it does not wait for settings")
            if answer["reached"]:
                return answer

    def reset_cluster_setting(self, key: str) -> dict:
        """Remove key's setting: every node runs it from its own file
        again. Admins only."""
        return self._do("DELETE", f"/api/cluster/settings/{_esc(key)}")

    # The cluster's backup keys (admin): the key slots every S3 backup
    # drive's bucket holds, each the backup master key wrapped by a key a
    # person keeps. A slot is {"id", "kind" ("recovery" or "passphrase"),
    # "created_at", "created_by"}; a repository written is {"drive_id",
    # "name", "location", "error"}, "error" empty when it was written.

    def backup_keys(self) -> dict:
        """{"slots": [...], "kit_issued": bool}: nothing that opens a slot."""
        return self._do("GET", "/api/cluster/backup/keys")

    def issue_backup_kit(self, replaces: str = "") -> dict:
        """Issue the emergency kit: {"kit": {"recovery_key",
        "repository_id", "slot"}, "repositories": [...]}. The recovery key
        is in this answer alone: core keeps no copy. A later kit names the
        recovery slot it replaces; one that names none is refused (409)."""
        body = {"replaces": replaces} if replaces else None
        return self._do("POST", "/api/cluster/backup/kit", body)

    def add_backup_passphrase(self, passphrase: str) -> dict:
        """Add a passphrase slot (at least 12 characters): {"slot",
        "repositories"}."""
        return self._do("POST", "/api/cluster/backup/keys", {"passphrase": passphrase})

    def remove_backup_key(self, slot_id: str) -> dict:
        """Remove a key slot from the cluster and every repository:
        {"repositories"}. The last slot is refused (409)."""
        return self._do("DELETE", f"/api/cluster/backup/keys/{_esc(slot_id)}")

    def supervision(self) -> list[dict]:
        """Whether each node's app instances take requests: one entry per
        node, {"node_id", "version", "instances", "error"}, each instance
        {"app", "node_id", "ready", "since", "reason", "failed_checks",
        "failed_calls", "history"}. Each node checks its own instances; a
        node that did not answer has "error"."""
        return self._do("GET", "/api/system/supervision").get("nodes", [])

    def list_groups(self) -> list[dict]:
        result = self._do("GET", "/api/groups")
        return result.get("groups", [])

    # ── Vault ──────────────────────────────────────────────────

    def vault_list_credentials(self) -> list[dict]:
        result = self._do("GET", "/apps/vault/api/credentials")
        return result.get("credentials", [])

    def vault_get_secrets(self, public_id: str) -> dict[str, str]:
        return self._do("GET", f"/apps/vault/api/credentials/{_esc(public_id)}/secrets")

    def vault_create_credential(self, name: str, url: str = "", keychain_sync: bool = False, data: Optional[dict] = None) -> dict:
        """Create a credential holding the secrets data, which are text:
        bytes, or a str holding a lone surrogate, raise NotTextError."""
        _credential_text(name, url, data)
        return self._do("POST", "/apps/vault/api/credentials", {
            "name": name, "url": url, "keychain_sync": keychain_sync, "data": data or {},
        })

    def vault_update_credential(self, public_id: str, name: str, url: str = "", keychain_sync: bool = False, data: Optional[dict] = None) -> None:
        _credential_text(name, url, data)
        self._do("PUT", f"/apps/vault/api/credentials/{_esc(public_id)}", {
            "name": name, "url": url, "keychain_sync": keychain_sync, "data": data or {},
        })

    def vault_update_secrets(self, public_id: str, data: dict) -> None:
        """Replace credential public_id's secret data, keeping its name and
        address: what a job writes for a token that rotates. A person needs
        write on it; a job needs both sides: its owner shares it with
        Localitas at write, and a role opens it to the job at write. The
        secrets are text (NotTextError)."""
        _credential_text("", "", data)
        self._do("PUT", f"/apps/vault/api/credentials/{_esc(public_id)}/secrets", {"data": data})

    def vault_delete_credential(self, public_id: str) -> None:
        self._do("DELETE", f"/apps/vault/api/credentials/{_esc(public_id)}")

    def vault_get_credential(self, public_id: str) -> dict:
        """Credential public_id's metadata, never its secrets."""
        return self._do("GET", f"/apps/vault/api/credentials/{_esc(public_id)}")

    def vault_regenerate_id(self, public_id: str) -> str:
        """Give credential public_id a new public ID, the old one no longer
        naming it, and return the new one. Its secrets are unchanged."""
        return self._do("POST", f"/apps/vault/api/credentials/{_esc(public_id)}/regenerate-id").get("public_id", "")

    def vault_list_members(self, public_id: str) -> list[dict]:
        """The users and groups credential public_id is shared with: each
        {"user_id" or "group_id", "permission"}."""
        return (self._do("GET", f"/apps/vault/api/credentials/{_esc(public_id)}/members") or {}).get("members", [])

    def vault_add_member(self, public_id: str, user_id: str = "", group_id: str = "", permission: str = "read") -> None:
        """Share credential public_id with a user or a group."""
        self._do("POST", f"/apps/vault/api/credentials/{_esc(public_id)}/members", {"user_id": user_id, "group_id": group_id, "permission": permission})

    def vault_remove_member(self, public_id: str, user_id: str = "", group_id: str = "") -> None:
        """Stop sharing credential public_id with a user or a group."""
        self._do("DELETE", f"/apps/vault/api/credentials/{_esc(public_id)}/members", {"user_id": user_id, "group_id": group_id})

    # ── Files ──────────────────────────────────────────────────

    def copy_node(self, node_id: str, parent_id: str = "", name: str = "", replace: bool = False) -> dict:
        """Copy node node_id, a folder with what is in it, into folder
        parent_id ("" or "root" for the root) as name: the new node, or with
        replace the node whose content it replaced. The copy counts toward
        the quota (507 when it does not fit); a folder is never copied into
        itself (400); a taken name without replace is a 409."""
        return self._do("POST", f"/apps/filesystem/api/nodes/{_esc(node_id)}/copy",
                        {"parent_id": parent_id, "name": name, "replace": replace})

    def upload_file(self, parent_id: str, name: str, src: Any, conflict: str = "",
                    chunk_bytes: int = 8 << 20, retries: int = 5, timeout: float = 300) -> dict:
        """Upload src (a path, bytes, or a seekable binary file object) into
        folder parent_id ("root" for the root) as name, as a resumable
        upload (tus 1.0, /apps/filesystem/api/uploads): chunk_bytes a
        request, and after a part that failed (a dropped connection, a node
        restarting) from where core says the upload is, up to retries times
        a part; a request answered 409 while an earlier request (a dropped
        part) still holds the upload is tried again the same way. A HEAD's
        404 or 410 is the upload lost. Returns the file's node. conflict is what a taken name does:
        "fail" (the default, a 409), "rename" or "replace". Refusals raise
        APIError: 413 past core.apps.filesystem.upload.max_bytes, 507 past
        the quota or a full disk, 409 a taken name, 404 a folder the caller
        cannot see or an upload whose node is gone."""
        opened = None
        if isinstance(src, (str, os.PathLike)):
            opened = open(src, "rb")
            f = opened
        elif isinstance(src, (bytes, bytearray, memoryview)):
            import io
            f = io.BytesIO(bytes(src))
        else:
            f = src
        try:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            meta = [f"parent_id {_b64(parent_id)}", f"name {_b64(name)}"]
            if conflict:
                meta.append(f"conflict {_b64(conflict)}")
            base = "/apps/filesystem/api/uploads"
            status, headers, body = self._tus("POST", base, None, timeout,
                                              {"Upload-Length": str(size), "Upload-Metadata": ",".join(meta)})
            if status != 201:
                raise APIError("POST", base, status, body)
            at = headers.get("Location", "")
            if not at.startswith(base + "/"):
                raise ValueError(f"upload {name}: core named the upload {at!r}")
            offset, failed = 0, 0

            def retry(method: str, status: Optional[int]) -> None:
                nonlocal failed
                failed += 1
                if failed > retries:
                    raise APIError(method, at, status or 0, f"the request kept failing ({failed} times)")
                time.sleep(0.5 * failed)

            while True:
                f.seek(offset)
                part = f.read(min(chunk_bytes, size - offset))
                try:
                    status, headers, body = self._tus("PATCH", at, part, timeout, {
                        "Content-Type": "application/offset+octet-stream", "Upload-Offset": str(offset)})
                except TransportError:
                    status = None
                if status == 204:
                    offset, failed = int(headers.get("Upload-Offset", "0")), 0
                    if offset >= size:
                        return self._do("GET", f"/apps/filesystem/api/nodes/{_esc(headers.get('Localitas-Node-Id', ''))}")
                    continue
                if status is not None and not _tus_retryable(status):
                    raise APIError("PATCH", at, status, body)
                retry("PATCH", status)
                # The next part goes from where core says the upload is, read
                # again until core tells it.
                while True:
                    try:
                        status, headers, body = self._tus("HEAD", at, None, timeout, {})
                    except TransportError:
                        status = None
                    if status == 200:
                        offset = int(headers.get("Upload-Offset", "0"))
                        break
                    if status in (404, 410):
                        raise APIError("HEAD", at, status, "the upload is gone; start it again")
                    if status is not None and not _tus_retryable(status):
                        raise APIError("HEAD", at, status, body)
                    retry("HEAD", status)
        finally:
            if opened is not None:
                opened.close()

    def _tus(self, method: str, path: str, data: Optional[bytes], timeout: float,
             headers: dict) -> tuple[int, dict, str]:
        """One tus request: its status, headers and body, an HTTP error
        included; no answer at all raises TransportError."""
        url = self._url(path)
        req = Request(url, data=data, method=method)
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        req.add_header("Tus-Resumable", "1.0.0")
        for k, v in headers.items():
            req.add_header(k, v)
        try:
            with urlopen(req, timeout=timeout) as resp:
                return resp.status, dict(resp.headers), resp.read().decode()
        except HTTPError as e:
            return e.code, dict(e.headers), e.read().decode()
        except (OSError, HTTPException) as e:
            raise _transport_error(method, url, e) from e
    def share_items(self, item_ids: list[str], level: str, user_id: str = "", group_id: str = "",
                    notify: bool = True) -> int:
        """Share every item of item_ids with user_id or group_id (one of
        them) at level ("read", "write" or "admin"), all or nothing: one the
        caller may not manage refuses them all (403, naming it), as do the
        grantee's own item or one in the trash (400). notify tells the
        people a share is newly made with. Returns how many were shared."""
        body = {"item_ids": item_ids, "level": level, "notify": notify}
        if user_id:
            body["user_id"] = user_id
        if group_id:
            body["group_id"] = group_id
        return (self._do("POST", "/apps/filesystem/api/shares", body) or {}).get("shared", 0)

    def add_to_my_files(self, item_id: str, parent_id: str = "root", name: str = "") -> dict:
        """Add item item_id, a file or folder shared with the caller, to their
        own files: a link in folder parent_id, named name (the item's own
        name when ""), named apart where the name is taken. The link grants
        nothing: it leads only as far as the share does, and is not listed
        once the share ends. Returns the link (its "target_kind" the item's
        kind)."""
        if not name:
            name = self._do("GET", f"/apps/filesystem/api/nodes/{_esc(item_id)}")["name"]
        return self._do("POST", "/apps/filesystem/api/nodes", {
            "kind": "link", "parent_id": parent_id, "name": name, "target_id": item_id, "conflict": "rename"})

    def group_member_ids(self, group_id: str) -> list[str]:
        """The ID of every user in group group_id, those of the groups it
        holds too, however deep."""
        return (self._do("GET", f"/api/groups/{_esc(group_id)}/members") or {}).get("user_ids", [])

    def quota(self) -> dict:
        """The caller's storage use and quota: {"used_bytes", "quota_bytes"
        (0 unlimited), "quota_set" (False: the default)}."""
        return self._do("GET", "/apps/filesystem/api/quota")

    def user_quota(self, user_id: str) -> dict:
        """User user_id's storage use and quota (admin)."""
        return self._do("GET", f"/apps/filesystem/api/users/{_esc(user_id)}/quota")

    def set_user_quota(self, user_id: str, quota_bytes: Optional[int]) -> dict:
        """Set user user_id's quota: bytes, 0 for unlimited, None for the
        default; returns their use under it (admin)."""
        return self._do("PUT", f"/apps/filesystem/api/users/{_esc(user_id)}/quota", {"quota_bytes": quota_bytes})

    def app_files(self) -> "AppFiles":
        """This app's own area of the managed files (AppFiles), named by the
        ID core gave the app (LOCALITAS_APP_ID)."""
        return AppFiles(self)

    # ── Metrics (TSDB) ─────────────────────────────────────────

    def ingest_metrics(self, metrics: list[dict]) -> int:
        """Ingest structured metric points. Each metric is a dict with keys
        name, value, and optionally type and tags. Returns the accepted count."""
        result = self._do("POST", "/apps/tsdb/api/ingest", {"metrics": metrics})
        return (result or {}).get("accepted", 0)

    def query_metrics(self, metric: str, from_time: Optional[datetime] = None, to_time: Optional[datetime] = None,
                      tags: Optional[dict[str, str]] = None) -> list[dict]:
        """The points of metric from from_time to to_time (core's default:
        the last hour), one series per tag set: each {"metric", "tags",
        "points": [{"timestamp", "value"}]}. tags keeps the series that
        carry every one of them; a tag value holds no comma. A naive
        datetime is this machine's local time."""
        query = {"metric": metric}
        if from_time is not None:
            query["from"] = _rfc3339(from_time)
        if to_time is not None:
            query["to"] = _rfc3339(to_time)
        if tags:
            query["tags"] = ",".join(f"{k}:{v}" for k, v in tags.items())
        return self._do("GET", "/apps/tsdb/api/query?" + urllib.parse.urlencode(query)) or []

    def ingest_dogstatsd(self, lines: str) -> int:
        """Ingest DogStatsD-format metric lines (text/plain). Returns accepted count."""
        url = self._url("/apps/tsdb/api/ingest")
        req = Request(url, data=lines.encode(), method="POST")
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        req.add_header("Content-Type", "text/plain")
        self._keyed(req)
        try:
            with urlopen(req, timeout=30) as resp:
                resp_body = resp.read().decode()
        except HTTPError as e:
            raise APIError("POST", "/apps/tsdb/api/ingest", e.code, e.read().decode()) from None
        except (OSError, HTTPException) as e:
            raise _transport_error("POST", url, e) from e
        return json.loads(resp_body).get("accepted", 0) if resp_body else 0

    # ── Notifications ──────────────────────────────────────────

    def create_notification(self, title: str, message: str = "", app: str = "", level: str = "",
                            to_user_id: str = "", to_admins: bool = False, delivery: str = "") -> None:
        """Create a notification in the caller's inbox, or in the inbox named.

        A person's token may name nobody: it goes to their own inbox. The
        node's own token has no inbox and must name one: to_user_id, or
        to_admins for everyone who is an admin. delivery "push" also sends
        it to each of its people's Pushover; "silent" shows no toast.
        """
        body = {"app": app, "level": level, "title": title, "message": message}
        if delivery:
            body["delivery"] = delivery
        if to_user_id:
            body["to"] = {"user_id": to_user_id}
        elif to_admins:
            body["to"] = {"admins": True}
        self._do("POST", "/api/notifications", body)

    # ── Cache ──────────────────────────────────────────────────

    def create_cache(self, name: str) -> None:
        """Create a named in-memory cache. Its name is text (NotTextError)."""
        self._do("POST", "/apps/cache/api/caches", {"name": _text("a cache's name", name)})

    def list_caches(self) -> list[dict]:
        """List all named caches."""
        return self._cache_do("GET", "/apps/cache/api/caches").get("caches", [])

    def delete_cache(self, name: str) -> None:
        """Delete a named cache. Cannot delete 'public_paths'."""
        self._do("DELETE", f"/apps/cache/api/caches/{_esc(name)}")

    def automation(self) -> "AutomationClient":
        """Return an AutomationClient for run management and async job signaling."""
        return AutomationClient(self)

    def cache(self, name: str) -> "CacheRef":
        """Return a CacheRef for key-value and data structure operations.

        Usage:
            sessions = client.cache("sessions")
            sessions.set("user:abc", '{"name":"Alice"}', ttl=1800)
            val = sessions.get("user:abc")
        """
        return CacheRef(self, name)

    def app(self, name: str) -> "AppRef":
        """Return an AppRef that calls the app ``name`` through core.

        Usage:
            forecast = client.app("weather").get("/api/forecast")
        """
        return AppRef(self, name)

    def db(self, name: str) -> "Connection":
        """A DB-API connection (``dbapi.Connection``) to the app's system
        database ``name``, through this client. Its ID is asked of core on
        first use, so making one never fails.

        Usage:
            cur = client.db("notes").cursor()
            cur.execute("SELECT id, title FROM notes")
        """
        from .dbapi import Connection

        if not name:
            raise ValueError("database name must not be empty")
        return Connection(self, name=name)

    # ── Transport ──────────────────────────────────────────────

    def _do(self, method: str, path: str, body: Any = None, timeout: float = 30,
            headers: Optional[dict[str, str]] = None) -> Any:
        url = self._url(path)
        data = None
        if body is not None:
            data = json.dumps(body, default=_json_default).encode()

        req = Request(url, data=data, method=method)
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        if data is not None:
            req.add_header("Content-Type", "application/json")
        for name, value in (headers or {}).items():
            req.add_header(name, value)
        self._keyed(req)

        try:
            with urlopen(req, timeout=timeout) as resp:
                resp_body = resp.read().decode()
        except HTTPError as e:
            raise APIError(method, path, e.code, e.read().decode(),
                           _retry_after(e.headers.get("Retry-After") if e.headers else None)) from None
        except (OSError, HTTPException) as e:
            raise _transport_error(method, url, e) from e
        if resp_body:
            return _json_loads(resp_body)
        return None

    def _do_text(self, method: str, path: str, text: Optional[str] = None,
                 content_type: str = "", timeout: float = 30) -> str:
        """Call core with a text body of ``content_type`` and return the
        answer's body as text."""
        url = self._url(path)
        req = Request(url, data=None if text is None else text.encode(), method=method)
        bearer = self._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        if content_type:
            req.add_header("Content-Type", content_type)
        self._keyed(req)
        try:
            with urlopen(req, timeout=timeout) as resp:
                return resp.read().decode()
        except HTTPError as e:
            raise APIError(method, path, e.code, e.read().decode()) from None
        except (OSError, HTTPException) as e:
            raise _transport_error(method, url, e) from e

    def _cache_do(self, method: str, path: str, body: Any = None) -> Any:
        """Call a cache data endpoint and return the result of core's envelope.
        Every string the cache is given is text: a body holding bytes, or a
        str with a lone surrogate, raises NotTextError before it is sent."""
        _texts("a cache's string", body)
        resp = self._do(method, path, body)
        if not isinstance(resp, dict) or "result" not in resp:
            raise ValueError(f"{method} {path}: response has no result envelope: {resp!r}")
        return resp["result"]


def _b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def _tus_retryable(status: int) -> bool:
    """Whether an upload's request answered status is tried again: 409, a
    wrong offset or the upload still held by an earlier request that has not
    let go (a dropped PATCH), or core failing."""
    return status == 409 or status >= 500


def _core_down(e: BaseException) -> bool:
    """Whether e says core's process is not there: it refused the connection,
    or dropped it without answering."""
    if isinstance(e, URLError) and not isinstance(e, HTTPError):
        e = e.reason if isinstance(e.reason, BaseException) else e
    return isinstance(e, (ConnectionRefusedError, ConnectionResetError))


def _app_not_answering(e: BaseException) -> bool:
    """Whether core could not take the app because the app did not answer it
    yet (502): its port closed, or health.json not served yet."""
    return isinstance(e, APIError) and e.status_code == 502


def _not_ready(e: BaseException) -> bool:
    """Whether a call failed because core could not take it yet: it answered
    503 (not ready), or its process is not there."""
    if isinstance(e, APIError):
        return e.status_code == 503
    return _core_down(e)


def _in_container() -> bool:
    if Path("/.dockerenv").exists():
        return True
    try:
        cgroup = Path("/proc/1/cgroup").read_text()
    except OSError:
        return False
    return any(k in cgroup for k in ("docker", "containerd", "kubepods"))


class Announcement:
    """An app's registration with core, made by LocalitasClient.announce."""

    def __init__(self, client: LocalitasClient, port: int):
        self._client = client
        self._url = f"http://localhost:{port}"
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._registering = False
        self._name = ""
        self._thread = None
        if _in_container():
            return
        self._thread = threading.Thread(target=self._run, name="localitas-announce", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        import logging

        log = logging.getLogger("localitas")
        redial = _REDIAL_FIRST
        # The last registration's 503: a ready node's is asked again after
        # its Retry-After.
        refused: Optional[BaseException] = None
        while True:
            try:
                if not self._client._wait_to_ask_again(refused, self._stop):
                    return
            except (APIError, OSError, ValueError) as e:
                log.error("waiting for core to be ready failed; the app at %s is not announced: %s", self._url, e)
                return
            with self._lock:
                if self._stop.is_set():
                    return
                self._registering = True
            name, err, refused = "", None, None
            try:
                name = (self._client._do("POST", "/apps/ext", {"url": self._url}) or {}).get("name", "")
            except (APIError, OSError, ValueError) as e:
                err = e
            with self._lock:
                self._registering = False
                if err is None:
                    self._name = name
            if err is None:
                log.info("announced %s at %s", name, self._url)
                return
            if self._stop.is_set():
                return
            if _app_not_answering(err):
                # The app announces before it serves: nothing tells this
                # thread when it starts answering, so core is asked again
                # after a bounded backoff.
                log.info("core cannot reach the app at %s yet; asking again in %.1fs: %s", self._url, redial, err)
                if self._stop.wait(redial):
                    return
                redial = min(2 * redial, _REDIAL_MAX)
                continue
            if not _not_ready(err):
                log.error("core refused the app at %s; it is not announced: %s", self._url, err)
                return
            log.info("core is not ready to take the app at %s; waiting for it: %s", self._url, err)
            refused = err

    @property
    def name(self) -> str:
        """The app core registered, or "" while core has not taken it."""
        if self._thread is not None and self._thread.is_alive():
            return ""
        return self._name

    def withdraw(self) -> None:
        """Stop announcing and take the app out of core, if core had taken it.
        A registration in flight is waited for, since core answers after
        taking the app and only its answer names it; a wait for core's
        readiness is left to end on its own, as it registers nothing."""
        with self._lock:
            self._stop.set()
            registering = self._registering
        if self._thread is not None and registering:
            self._thread.join()
        if self._name:
            self._client._do("DELETE", f"/apps/ext/{_esc(self._name)}")
            self._name = ""


_APP_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


def _check_app_name(name: str) -> None:
    if not isinstance(name, str) or not _APP_NAME.match(name):
        raise ValueError(f"app name {name!r} must match {_APP_NAME.pattern}")


def _check_app_path(path: str) -> None:
    if not isinstance(path, str) or not path.startswith("/") or path.startswith("//"):
        raise ValueError(f"app path {path!r} must start with a single /: a path, never an address")
    if "\\" in path:
        raise ValueError(f"app path {path!r} must not contain a backslash")
    parts = urllib.parse.urlsplit(path)
    if parts.scheme or parts.netloc:
        raise ValueError(f"app path {path!r} must not name a scheme or host")


class AppRef:
    """Another app, called by name through core at /apps/ext/<name><path>
    with the client's token. Each call returns the decoded JSON answer (None
    for an empty one) and raises APIError for a 4xx or 5xx."""

    def __init__(self, client: LocalitasClient, name: str):
        _check_app_name(name)
        self._client = client
        self.name = name

    def _call(self, method: str, path: str, body: Any = None) -> Any:
        _check_app_path(path)
        return self._client._do(method, f"/apps/ext/{self.name}{path}", body)

    def get(self, path: str) -> Any:
        return self._call("GET", path)

    def post(self, path: str, body: Any = None) -> Any:
        return self._call("POST", path, body)

    def put(self, path: str, body: Any = None) -> Any:
        return self._call("PUT", path, body)

    def delete(self, path: str) -> Any:
        return self._call("DELETE", path)


def _esc(s: str) -> str:
    return urllib.parse.quote(str(s), safe="")


class NoAppIDError(ConfigError):
    """The app knows no ID of its own (LOCALITAS_APP_ID): it has no area of
    its own files."""


class AppFiles:
    """This app's own area of the cluster's managed files: the tree core keeps
    for the app under its ID (owner app:<its ID>), replicated as every
    managed file is. The app reaches it with its own token and no role, as it
    reaches its own databases and caches; no person, admin or other app
    does. When the app is uninstalled its files go to the area's trash. Hold
    a file by its ID: its path only shows where it is."""

    def __init__(self, client: "LocalitasClient"):
        self._client = client
        app_id = os.environ.get(APP_ID_VAR, "")
        self._owner = f"app:{app_id}" if app_id else ""

    def _path(self, rest: str, query: Optional[dict] = None) -> str:
        if not self._owner:
            raise NoAppIDError(f"{APP_ID_VAR} is not set: core sets it for every app it starts; "
                               "an app's own files are kept under its ID")
        q = dict(query or {}, owner_id=self._owner)
        return "/apps/filesystem/api/nodes" + rest + "?" + urllib.parse.urlencode(q)

    def _bytes(self, method: str, path: str, data: Optional[bytes], headers: dict,
               timeout: float) -> tuple[int, dict, bytes]:
        url = self._client._url(path)
        req = Request(url, data=data, method=method)
        bearer = self._client._bearer()
        if bearer:
            req.add_header("Authorization", f"Bearer {bearer}")
        for k, v in headers.items():
            req.add_header(k, v)
        self._client._keyed(req)
        try:
            with urlopen(req, timeout=timeout) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except HTTPError as e:
            raise APIError(method, path, e.code, e.read().decode(errors="replace"),
                           _retry_after(e.headers.get("Retry-After") if e.headers else None)) from None
        except (OSError, HTTPException) as e:
            raise _transport_error(method, url, e) from e

    def create(self, folder: str, name: str, data: bytes, timeout: float = 300) -> dict:
        """Store data as a new file named name in the area's folder folder, a
        path made as needed ("" for the area's top), under a free variant of
        the name where it is taken ("name (2).ext"); returns its node."""
        query = {"name": name, "conflict": "rename"}
        if folder:
            query["folder"] = folder
        path = self._path("", query)
        _, _, body = self._bytes("POST", path, bytes(data), {"Content-Type": "application/octet-stream"}, timeout)
        node = _json_loads(body.decode())
        if not node.get("id"):
            raise ValueError(f"core stored {name} but named no file ID")
        return node

    def stat(self, file_id: str) -> dict:
        """The area's file or folder file_id."""
        return self._client._do("GET", self._path(f"/{_esc(file_id)}"))

    def remove(self, file_id: str) -> None:
        """Move the area's file or folder file_id to the area's trash."""
        self._client._do("DELETE", self._path(f"/{_esc(file_id)}"))

    def read_range(self, file_id: str, offset: int, length: int, timeout: float = 60) -> bytes:
        """The length bytes of the area's file file_id from offset, read from
        whichever node holds them. Core's answer must be those bytes (206
        from offset): the whole file, or bytes from elsewhere, raises
        ValueError, never bytes at the wrong place."""
        if offset < 0 or length <= 0:
            raise ValueError(f"a range of {length} bytes from {offset} is no range")
        path = self._path(f"/{_esc(file_id)}/content")
        status, headers, body = self._bytes("GET", path, None, {"Range": f"bytes={offset}-{offset + length - 1}"}, timeout)
        got = re.fullmatch(r"bytes (\d+)-\d+/(\d+|\*)", headers.get("Content-Range", ""))
        if status != 206 or not got or int(got.group(1)) != offset:
            raise ValueError(f"asked core for bytes {offset}-{offset + length - 1} of {file_id}, "
                             f"it answered {status} {headers.get('Content-Range', '')!r}")
        return body[:length]


def _variables_path(cluster: bool) -> str:
    """Where the caller's variables are, or the cluster's."""
    return "/apps/automation/api/cluster-variables" if cluster else "/apps/automation/api/variables"


# The levels an automation is shared at (Airflow's can_read and can_edit
# per DAG; Google Drive's viewer, editor, owner).
SHARE_READ = "read"
SHARE_WRITE = "write"
SHARE_ADMIN = "admin"
SHARE_LEVELS = (SHARE_READ, SHARE_WRITE, SHARE_ADMIN)


def _map_index(i) -> int:
    """A mapped task instance's index: an int from 0."""
    if not isinstance(i, int) or isinstance(i, bool) or i < 0:
        raise ValueError(f"map_index must be an instance's index from 0, got {i!r}")
    return i


def _rfc3339(at: datetime) -> str:
    return at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _is_miss(e: APIError) -> bool:
    """A 404 the cache answered for an absent key, member or element.
    An unknown cache is a plain-text 404 and is not a miss."""
    if e.status_code != 404:
        return False
    try:
        body = json.loads(e.body)
    except ValueError:
        return False
    return isinstance(body, dict) and bool(body.get("error"))


class CacheRef:
    """Reference to a named cache. Provides Redis-like key-value operations
    and typed data structure accessors.

    Example::

        client = LocalitasClient.default()
        cache = client.cache("sessions")

        # Key-value with TTL (30 min)
        cache.set("user:abc", '{"name":"Alice"}', ttl=1800)
        val = cache.get("user:abc")  # '{"name":"Alice"}'
        cache.delete("user:abc")

        # Rate limiting (atomic incr + TTL on first call)
        count = cache.incr_with_ttl("rate:ip:1.2.3.4", delta=1, ttl=60)
        if count > 100:
            raise Exception("rate limited")

        # Distributed lock
        acquired = cache.set_nx("lock:resource", "owner-1", ttl=30)

        # Data structures
        recent = cache.list("recent_searches")
        recent.rpush("golang", "sqlite")
        recent.range(0, 9)  # last 10

        tags = cache.set_store("article:tags")
        tags.add("python", "go", "rust")

        user = cache.hash("user:123")
        user.set({"name": "Alice", "email": "alice@example.com"})
        user.to_json()  # '{"email":"alice@...","name":"Alice"}'

        lb = cache.sorted_set("leaderboard")
        lb.add(("alice", 1500), ("bob", 2100))
        lb.range(-10, -1)  # top 10

        jobs = cache.queue("bg_jobs", max_size=1000)
        jobs.enqueue('{"type":"email"}')
        job = jobs.dequeue()  # oldest first

        undo = cache.stack("undo", max_size=50)
        undo.push('{"action":"delete"}')
        action = undo.pop()  # newest first

        # Durable PubSub (bounded, auto-expires after 2 weeks)
        ch = cache.pubsub("notifications", max_size=1000, max_age_seconds=1209600)
        ch.publish('{"type":"user.signup"}')
        msgs = ch.read("audit-service", count=50)

        # Live delivery over the cache's WebSocket
        ws = cache.subscribe("notifications", "audit-service", print)
        ws.close()
    """

    def __init__(self, client: LocalitasClient, name: str):
        import threading

        self._client = client
        self._name = name
        self._base = f"/apps/cache/api/caches/{_esc(name)}"
        self._socket: Optional["PubSubWS"] = None
        self._socket_lock = threading.Lock()

    # ── Live pub/sub ───────────────────────────────────────────

    def _pubsub_ws(self) -> "PubSubWS":
        with self._socket_lock:
            if self._socket is None:
                url = websocket_url(self._client.base_url, f"/apps/cache/ws/{_esc(self._name)}")
                self._socket = PubSubWS(url, self._client._bearer())
            return self._socket

    def subscribe(self, channel: str, consumer: str, callback) -> "PubSubWS":
        """``PubSubWS.subscribe`` on this cache's WebSocket, opened from the
        client's URL and token on first use and shared by later calls on
        this ref. Returns the socket, to ``close()`` it."""
        ws = self._pubsub_ws()
        ws.subscribe(channel, consumer, callback)
        return ws

    def watch(self, channel: str, after_seq: int, callback) -> "PubSubWS":
        """``PubSubWS.watch`` on this cache's shared WebSocket; returns it."""
        ws = self._pubsub_ws()
        ws.watch(channel, after_seq, callback)
        return ws

    def watch_latest(self, channel: str, callback) -> "PubSubWS":
        """``PubSubWS.watch_latest`` on this cache's shared WebSocket; returns it."""
        ws = self._pubsub_ws()
        ws.watch_latest(channel, callback)
        return ws

    # ── KV ─────────────────────────────────────────────────────

    def get(self, key: str) -> Optional[str]:
        """Get a key's value. Returns None on miss."""
        return self._get(f"{self._base}/keys/{_cache_key(key)}")

    def get_consistent(self, key: str) -> Optional[str]:
        """``get`` that sees every write committed before it, through whichever
        node it entered: a plain read answers from that node's own copy, which
        may not yet hold a write made through another node a moment ago. Use
        it where a stale value is wrong, such as a count of failed logons."""
        return self._get(f"{self._base}/keys/{_cache_key(key)}?consistent=true")

    def _get(self, path: str) -> Optional[str]:
        try:
            return self._client._cache_do("GET", path).get("value")
        except APIError as e:
            if _is_miss(e):
                return None
            raise

    def set(self, key: str, value: str, ttl: int = 0) -> None:
        """Set a key with optional TTL in seconds. TTL 0 = no expiry. The
        value is text: bytes, or a str holding a lone surrogate, raise
        NotTextError."""
        path = f"{self._base}/keys/{_cache_key(key)}"
        self._client._cache_do("PUT", path, {"value": _text(f"the value of cache key {key!r}", value), "ttl": ttl})

    def ttl(self, key: str) -> int:
        """Remaining time-to-live in seconds: -1 if the key has no expiry, -2
        if it doesn't exist or has expired. An unknown cache raises."""
        try:
            result = self._client._cache_do("GET", f"{self._base}/keys/{_cache_key(key)}")
            return result.get("ttl_remaining", 0)
        except APIError as e:
            if _is_miss(e):
                return -2
            raise

    def expire(self, key: str, ttl: int) -> bool:
        """Set or update the TTL (seconds) of an existing key. Returns False
        if the key doesn't exist; a non-positive ttl raises (400)."""
        try:
            self._client._cache_do("POST", f"{self._base}/keys/expire/{_cache_key(key)}", {"ttl": ttl})
            return True
        except APIError as e:
            if _is_miss(e):
                return False
            raise

    def get_set(self, key: str, value: str, ttl: int = 0) -> Optional[str]:
        """Atomically set a key and return its old value, or None if it had none."""
        path = f"{self._base}/keys/getset/{_cache_key(key)}"
        result = self._client._cache_do("POST", path, {"value": _text(f"the value of cache key {key!r}", value), "ttl": ttl})
        return result.get("old_value") if result.get("had_old") else None

    def delete(self, key: str) -> None:
        """Delete a key."""
        self._client._cache_do("DELETE", f"{self._base}/keys/{_cache_key(key)}")

    def incr(self, key: str, delta: int = 1) -> int:
        """Atomically increment a key. Creates with delta if missing."""
        result = self._client._cache_do("POST", f"{self._base}/keys/incr/{_cache_key(key)}", {"delta": delta})
        return result.get("value", 0)

    def incr_with_ttl(self, key: str, delta: int = 1, ttl: int = 60) -> int:
        """Atomic increment + set TTL only on first call. For rate limiting."""
        result = self._client._cache_do("POST", f"{self._base}/keys/incrttl/{_cache_key(key)}", {"delta": delta, "ttl": ttl})
        return result.get("value", 0)

    def set_nx(self, key: str, value: str, ttl: int = 0) -> bool:
        """Set only if key doesn't exist. Returns True if set. For distributed locks."""
        path = f"{self._base}/keys/setnx/{_cache_key(key)}"
        result = self._client._cache_do("POST", path, {"value": _text(f"the value of cache key {key!r}", value), "ttl": ttl})
        return result.get("acquired", False)

    def keys(self, pattern: str = "*") -> list[str]:
        """List keys matching glob pattern (* = any, ? = single char)."""
        result = self._client._cache_do("GET", f"{self._base}/keys?pattern={_esc(pattern)}")
        return result.get("keys", [])

    def flush(self) -> None:
        """Delete all keys, lists, sets, hashes in this cache."""
        self._client._cache_do("POST", f"{self._base}/flush")

    def stats(self) -> dict:
        """Get cache stats: hits, misses, sets, deletes, evictions, key_count, hit_rate."""
        return self._client._cache_do("GET", f"{self._base}/stats")

    # ── Data structure accessors ───────────────────────────────

    def list(self, name: str) -> "ListRef":
        """Return a ListRef for double-headed deque operations."""
        return ListRef(self, name)

    def set_store(self, name: str) -> "SetRef":
        """Return a SetRef for unique unordered set operations."""
        return SetRef(self, name)

    def hash(self, name: str) -> "HashRef":
        """Return a HashRef for field→value map operations."""
        return HashRef(self, name)

    def sorted_set(self, name: str) -> "SortedSetRef":
        """Return a SortedSetRef for score-ordered member operations."""
        return SortedSetRef(self, name)

    def queue(self, name: str, max_size: int = 0) -> "QueueRef":
        """Return a QueueRef for FIFO queue operations. max_size=0 for unbounded."""
        return QueueRef(self, name, max_size)

    def stack(self, name: str, max_size: int = 0) -> "StackRef":
        """Return a StackRef for LIFO stack operations. max_size=0 for unbounded."""
        return StackRef(self, name, max_size)

    def pubsub(self, channel: str, max_size: int = 0, max_age_seconds: int = 0) -> "PubSubRef":
        """Return a PubSubRef for durable pub/sub operations.

        Args:
            channel: Channel name.
            max_size: Bound by count (0 = unbounded).
            max_age_seconds: Auto-expire messages older than this (0 = unbounded).
        """
        return PubSubRef(self, channel, max_size, max_age_seconds)


class ListRef:
    """Double-headed deque. Push/pop from both ends.

    Example::

        recent = cache.list("recent_searches")
        recent.rpush("golang", "sqlite", "raft")  # append to tail
        recent.lpush("newest")                     # prepend to head
        recent.range(0, -1)   # ["newest", "golang", "sqlite", "raft"]
        recent.lpop()         # "newest" (from head)
        recent.rpop()         # "raft" (from tail)
    """

    def __init__(self, cache: CacheRef, name: str):
        self._cache = cache
        self._name = name
        self._base = f"{cache._base}/lists/{_esc(name)}"

    def lpush(self, *values: str) -> int:
        """Prepend values to head. Returns new length."""
        r = self._cache._client._cache_do("POST", f"{self._base}/lpush", {"values": list(values)})
        return r.get("length", 0)

    def rpush(self, *values: str) -> int:
        """Append values to tail. Returns new length."""
        r = self._cache._client._cache_do("POST", f"{self._base}/rpush", {"values": list(values)})
        return r.get("length", 0)

    def lpop(self) -> Optional[str]:
        """Remove and return first element. None if empty."""
        try:
            r = self._cache._client._cache_do("POST", f"{self._base}/lpop")
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise

    def rpop(self) -> Optional[str]:
        """Remove and return last element. None if empty."""
        try:
            r = self._cache._client._cache_do("POST", f"{self._base}/rpop")
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise

    def range(self, start: int = 0, stop: int = -1) -> list[str]:
        """Return elements from start to stop (inclusive, 0-based, negative from end)."""
        r = self._cache._client._cache_do("GET", f"{self._base}?start={start}&stop={stop}")
        return r.get("values", [])

    def len(self) -> int:
        """Return the length of the list."""
        r = self._cache._client._cache_do("GET", f"{self._base}?start=0&stop=-1")
        return r.get("length", 0)

    def delete(self) -> None:
        """Delete the entire list."""
        self._cache._client._cache_do("DELETE", self._base)


class SetRef:
    """Unique unordered set. Duplicates silently ignored.

    Example::

        tags = cache.set_store("article:123:tags")
        tags.add("go", "rust", "python", "go")  # 3 added (go deduped)
        tags.members()  # ["go", "python", "rust"] (sorted)
        tags.rem("rust")
    """

    def __init__(self, cache: CacheRef, name: str):
        self._cache = cache
        self._base = f"{cache._base}/sets/{_esc(name)}"

    def add(self, *members: str) -> int:
        """Add members. Returns count of new members added."""
        r = self._cache._client._cache_do("POST", f"{self._base}/add", {"members": list(members)})
        return r.get("added", 0)

    def rem(self, *members: str) -> int:
        """Remove members. Returns count removed."""
        r = self._cache._client._cache_do("POST", f"{self._base}/rem", {"members": list(members)})
        return r.get("removed", 0)

    def members(self) -> list[str]:
        """Return all members, sorted."""
        r = self._cache._client._cache_do("GET", self._base)
        return r.get("members", [])

    def delete(self) -> None:
        """Delete the entire set."""
        self._cache._client._cache_do("DELETE", self._base)


class HashRef:
    """Field→value map. Store structured data without JSON serialization.

    Example::

        user = cache.hash("user:123")
        user.set({"name": "Alice", "email": "alice@example.com", "role": "admin"})
        user.get("name")     # "Alice"
        user.get_all()       # {"email": "alice@...", "name": "Alice", "role": "admin"}
        user.to_json()       # '{"email":"alice@...","name":"Alice","role":"admin"}'
        user.from_json('{"city": "NYC"}')  # adds/updates fields from JSON
    """

    def __init__(self, cache: CacheRef, name: str):
        self._cache = cache
        self._base = f"{cache._base}/hashes/{_esc(name)}"

    def set(self, fields: dict[str, str]) -> None:
        """Set one or more fields. Upserts existing."""
        self._cache._client._cache_do("PUT", self._base, {"fields": fields})

    def get(self, field: str) -> Optional[str]:
        """Get a single field's value. None if missing."""
        try:
            r = self._cache._client._cache_do("GET", f"{self._base}/fields/{_esc(field)}")
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise

    def get_all(self) -> dict[str, str]:
        """Get all fields."""
        r = self._cache._client._cache_do("GET", self._base)
        return r.get("fields", {})

    def to_json(self) -> str:
        """Serialize hash to JSON string."""
        r = self._cache._client._cache_do("GET", f"{self._base}/json")
        return r.get("json", "{}")

    def from_json(self, json_str: str) -> None:
        """Populate hash from JSON object string."""
        self._cache._client._cache_do("PUT", f"{self._base}/json", {"json": json_str})

    def delete_fields(self, *fields: str) -> int:
        """Remove fields from the hash. Returns the number removed."""
        removed = 0
        for field in fields:
            r = self._cache._client._cache_do("DELETE", f"{self._base}/fields/{_esc(field)}")
            removed += r.get("removed", 0)
        return removed

    def delete(self) -> None:
        """Delete the entire hash."""
        self._cache._client._cache_do("DELETE", self._base)


class SortedSetRef:
    """Members ordered by score. For leaderboards and priority queues.

    Example::

        lb = cache.sorted_set("leaderboard")
        lb.add(("alice", 1500), ("bob", 2100), ("charlie", 1800))
        lb.range(0, -1)           # all, lowest score first
        lb.range(-3, -1)          # top 3
        lb.rank("bob")            # 2 (0-based, lowest=0)
        lb.score("alice")         # 1500.0
        lb.incr_by("alice", 300)  # 1800.0
    """

    def __init__(self, cache: CacheRef, name: str):
        self._cache = cache
        self._base = f"{cache._base}/zsets/{_esc(name)}"

    def add(self, *entries: tuple[str, float]) -> int:
        """Add (member, score) pairs. Returns count of new members."""
        r = self._cache._client._cache_do("POST", f"{self._base}/add", {
            "entries": [{"member": m, "score": s} for m, s in entries],
        })
        return r.get("added", 0)

    def score(self, member: str) -> Optional[float]:
        """Get score of a member. None if not found."""
        try:
            r = self._cache._client._cache_do("GET", f"{self._base}/score/{_esc(member)}")
            return r.get("score")
        except APIError as e:
            if _is_miss(e):
                return None
            raise

    def rank(self, member: str) -> int:
        """Get 0-based rank (lowest score = 0). -1 if not found."""
        try:
            r = self._cache._client._cache_do("GET", f"{self._base}/rank/{_esc(member)}")
            return r.get("rank", -1)
        except APIError as e:
            if _is_miss(e):
                return -1
            raise

    def range(self, start: int = 0, stop: int = -1) -> list[dict]:
        """Return entries by rank range. Each: {"member": str, "score": float}."""
        r = self._cache._client._cache_do("GET", f"{self._base}?start={start}&stop={stop}")
        return r.get("entries", [])

    def range_by_score(self, min_score: float, max_score: float) -> list[dict]:
        """Return entries with scores between min_score and max_score (inclusive)."""
        query = urllib.parse.urlencode({"min": min_score, "max": max_score})
        r = self._cache._client._cache_do("GET", f"{self._base}/byscore?{query}")
        return r.get("entries", [])

    def rem(self, *members: str) -> int:
        """Remove members. Returns count removed."""
        r = self._cache._client._cache_do("POST", f"{self._base}/rem", {"members": list(members)})
        return r.get("removed", 0)

    def incr_by(self, member: str, delta: float) -> float:
        """Increment member's score. Creates with delta if new."""
        r = self._cache._client._cache_do("POST", f"{self._base}/incrby", {"member": member, "delta": delta})
        return r.get("score", 0)

    def delete(self) -> None:
        """Delete the entire sorted set."""
        self._cache._client._cache_do("DELETE", self._base)


class QueueRef:
    """FIFO queue. Bounded queues (max_size > 0) drop oldest on overflow.

    Example::

        jobs = cache.queue("email_jobs", max_size=1000)
        jobs.enqueue('{"to": "alice@example.com"}')
        jobs.enqueue('{"to": "bob@example.com"}')
        job = jobs.dequeue()  # oldest first: alice's email
        next_job = jobs.peek()  # bob's email (not removed)
    """

    def __init__(self, cache: CacheRef, name: str, max_size: int):
        self._cache = cache
        self._name = name
        self._max_size = max_size
        self._base = f"{cache._base}/queues/{_esc(name)}"

    def enqueue(self, value: str) -> int:
        """Add to back. Returns new length."""
        r = self._cache._client._cache_do("POST", f"{self._base}/enqueue", {
            "value": value, "max_size": self._max_size,
        })
        return r.get("length", 0)

    def dequeue(self) -> Optional[str]:
        """Remove and return front element (oldest). None if empty."""
        try:
            r = self._cache._client._cache_do("POST", f"{self._base}/dequeue")
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise

    def peek(self) -> Optional[str]:
        """Return front element without removing. None if empty."""
        try:
            r = self._cache._client._cache_do("GET", self._base)
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise


class StackRef:
    """LIFO stack. Bounded stacks (max_size > 0) drop bottom on overflow.

    Example::

        undo = cache.stack("undo_history", max_size=50)
        undo.push('{"action": "delete", "file": "doc.txt"}')
        undo.push('{"action": "rename", "from": "a.txt", "to": "b.txt"}')
        last = undo.pop()   # rename action (newest)
        top = undo.peek()   # delete action (not removed)
    """

    def __init__(self, cache: CacheRef, name: str, max_size: int):
        self._cache = cache
        self._max_size = max_size
        self._base = f"{cache._base}/stacks/{_esc(name)}"

    def push(self, value: str) -> int:
        """Push to top. Returns new length."""
        r = self._cache._client._cache_do("POST", f"{self._base}/push", {
            "value": value, "max_size": self._max_size,
        })
        return r.get("length", 0)

    def pop(self) -> Optional[str]:
        """Pop top element (newest). None if empty."""
        try:
            r = self._cache._client._cache_do("POST", f"{self._base}/pop")
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise

    def peek(self) -> Optional[str]:
        """Return top element without removing. None if empty."""
        try:
            r = self._cache._client._cache_do("GET", self._base)
            return r.get("value")
        except APIError as e:
            if _is_miss(e): return None
            raise


class PubSubRef:
    """Durable pub/sub channel with broadcast and consumer group support.

    Broadcast: every consumer sees every message, cursor auto-advances.
    Consumer groups: round-robin with acknowledgment.

    Example::

        # Bounded channel (last 1000, expire after 2 weeks)
        ch = cache.pubsub("notifications", max_size=1000, max_age_seconds=1209600)

        # Publish
        ch.publish('{"type": "user.signup", "user": "alice"}')

        # Broadcast read (each consumer sees ALL messages)
        msgs = ch.read("audit-service", count=50)

        # Consumer group (round-robin with ack)
        ch.create_group("email_workers")
        msg = ch.claim("email_workers", "worker-1")
        if msg:
            process(msg)
            ch.ack("email_workers", msg["seq"])
    """

    def __init__(self, cache: CacheRef, channel: str, max_size: int, max_age_seconds: int):
        self._cache = cache
        self._channel = channel
        self._max_size = max_size
        self._max_age_seconds = max_age_seconds
        self._base = f"{cache._base}/pubsub/{_esc(channel)}"

    def publish(self, value: str) -> int:
        """Publish a message. Returns sequence number."""
        body: dict[str, Any] = {"value": value}
        if self._max_size > 0:
            body["max_size"] = self._max_size
        if self._max_age_seconds > 0:
            body["max_age_seconds"] = self._max_age_seconds
        r = self._cache._client._cache_do("POST", f"{self._base}/publish", body)
        return r.get("seq", 0)

    def read(self, consumer_id: str, count: int = 50) -> list[dict]:
        """Read new messages since consumer's last position."""
        r = self._cache._client._cache_do("GET",
            f"{self._base}/read?consumer={_esc(consumer_id)}&count={count}")
        return r.get("messages", [])

    def create_group(self, group_name: str) -> None:
        """Create a consumer group (starts from current position)."""
        self._cache._client._cache_do("POST", f"{self._base}/group/{_esc(group_name)}")

    def claim(self, group_name: str, consumer_id: str) -> Optional[dict]:
        """Claim next unclaimed message in group. None if no messages."""
        r = self._cache._client._cache_do("POST",
            f"{self._base}/group/{_esc(group_name)}/claim?consumer={_esc(consumer_id)}")
        msg = r.get("message")
        return msg

    def ack(self, group_name: str, seq: int) -> None:
        """Acknowledge a claimed message."""
        self._cache._client._cache_do("POST",
            f"{self._base}/group/{_esc(group_name)}/ack", {"seq": seq})

    def reclaim(self, group_name: str, consumer_id: str, timeout: int = 30) -> list[dict]:
        """Re-assign to consumer_id the group's messages pending longer than
        timeout seconds without an ack, and return them."""
        query = urllib.parse.urlencode({"consumer": consumer_id, "timeout": timeout})
        r = self._cache._client._cache_do("POST",
            f"{self._base}/group/{_esc(group_name)}/reclaim?{query}")
        return r.get("messages", [])

    def trim(self, max_age_seconds: int) -> int:
        """Remove messages older than max_age_seconds. Returns the number
        removed; a non-positive age raises (400)."""
        r = self._cache._client._cache_do("POST", f"{self._base}/trim", {"max_age": max_age_seconds})
        return r.get("removed", 0)

    def delete(self) -> None:
        """Delete channel and all messages."""
        self._cache._client._cache_do("DELETE", self._base)

    def info(self) -> dict:
        """Describe the channel on the node asked: name, message_count,
        last_message_at and last_seq (all zero for an empty channel)."""
        return self._cache._client._cache_do("GET", self._base)

    def last_seq(self) -> int:
        """The newest message's sequence number on the node asked. Note it
        before starting something whose outcome is published here, then
        ``PubSubWS.watch`` after it, and the outcome cannot be missed."""
        return self.info().get("last_seq", 0)


IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"

# WEBHOOK_SIGNATURE_HEADER carries an automation webhook request's signature.
WEBHOOK_SIGNATURE_HEADER = "Localitas-Signature"


def sign_webhook(secret: str, body: bytes, at: Optional[float] = None) -> str:
    """The Localitas-Signature header value of ``body`` (the exact bytes
    sent) at ``at`` (unix seconds, now by default) with the webhook's
    ``secret``: ``t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">``.
    The request needs no token."""
    t = str(int(time.time() if at is None else at))
    mac = hmac.new(secret.encode(), t.encode() + b"." + body, hashlib.sha256)
    return f"t={t},v1={mac.hexdigest()}"


# GITHUB_SIGNATURE_HEADER carries a webhook request's signature in GitHub's
# format, which core also takes.
GITHUB_SIGNATURE_HEADER = "X-Hub-Signature-256"


def sign_webhook_github(secret: str, body: bytes) -> str:
    """The X-Hub-Signature-256 value GitHub sends for ``body`` signed with
    ``secret``: ``sha256=<hex HMAC-SHA256 of the body>``. It has no
    timestamp, so core keys its run by the signature alone."""
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def webhook_payload(run: Optional[dict]) -> Optional[dict]:
    """The request a run its webhook started carries as its ``event_data``,
    and its tasks read as ``{{event.body.<field>}}`` and
    ``{{event.headers.<name>}}``: ``{"body": <the JSON body>, "headers":
    {...}}``, the headers that say what the delivery is keyed in lower case
    with - as _ (``x_github_event``, ``x_github_delivery``, ...), never a
    signature, token or cookie. None for any other run."""
    if not run or run.get("triggered_by") != "webhook":
        return None
    data = run.get("event_data")
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            return None
    if not isinstance(data, dict) or not isinstance(data.get("headers"), dict):
        return None
    return {"body": data.get("body"), "headers": data["headers"]}


def _header(headers, name: str) -> str:
    value = headers.get(name)
    if value is None and isinstance(headers, Mapping):
        wanted = name.lower()
        value = next((v for k, v in headers.items() if k.lower() == wanted), None)
    return value or ""


def _run_and_key(source) -> tuple[str, str]:
    """The run ID and Idempotency-Key of a run ID string, a request, or its
    headers."""
    if isinstance(source, str) or not source:
        return source or "", ""
    try:
        headers = source.headers
    except AttributeError:
        headers = source
    return _header(headers, AUTOMATION_RUN_ID_HEADER), _header(headers, IDEMPOTENCY_KEY_HEADER)


class AutomationClient:
    """Client for automation run management and async job signaling."""

    def __init__(self, client: "LocalitasClient"):
        self._client = client

    def create(self, request: "CreateAutomationRequest") -> dict:
        """Create an automation from a typed request (see
        ``localitas_client.automation``) and return the one core made."""
        return self._client._do("POST", "/apps/automation/api/automations", request.to_dict())

    def trigger(self, automation_id: str, conf: Optional[dict] = None, idempotency_key: Optional[str] = None,
                trigger_info: Optional[str] = None) -> dict:
        """Trigger an automation and return the run: by its ID, or, for a
        job an app declared, by the key it was declared under. ``conf`` sets
        some of its params; core checks it against them (APIError 400 naming
        what is wrong) and the run stores the params with their defaults
        under it, as its ``event_data``. ``idempotency_key`` names the run: the
        same trigger sent again makes no second run and returns the run the
        key made; the key with another conf is APIError 409."""
        body = None
        if conf is not None or trigger_info:
            body = {k: v for k, v in (("trigger_info", trigger_info), ("conf", conf)) if v is not None}
        headers = {IDEMPOTENCY_KEY_HEADER: idempotency_key} if idempotency_key else None
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/trigger", body,
                                headers=headers)

    def get_run(self, run_id: str) -> dict:
        """Get a run by ID."""
        return self._client._do("GET", f"/apps/automation/api/runs/{run_id}")

    def list_runs(self, automation_id: str, limit: int = 0, offset: int = 0) -> list:
        """The automation's newest runs, at most ``limit`` (core's default
        when 0), after skipping ``offset``."""
        query = {k: v for k, v in (("limit", limit), ("offset", offset)) if v > 0}
        path = f"/apps/automation/api/automations/{_esc(automation_id)}/runs"
        if query:
            path += "?" + urllib.parse.urlencode(query)
        return self._client._do("GET", path).get("runs") or []

    def rerun(self, run_id: str, from_: str = "start") -> dict:
        """Run a finished run again as its next try, from ``"start"`` or
        ``"failed"``; a run still going raises core's 409."""
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/rerun", {"from": from_})

    def set_run_state(self, run_id: str, state: str, reason: str = "") -> dict:
        """End a run still going as ``state`` (``"failed"``, to cancel it, or
        ``"success"``): a running task ends in it (its call given up), a task
        waiting to start is skipped, and the run's timeline records who did it
        and why. A finished run raises core's 409."""
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/state",
                                {"state": state, "reason": reason})

    def set_task_state(self, run_id: str, task: str, state: str, downstream: bool = False,
                       upstream: bool = False, reason: str = "", map_index: Optional[int] = None) -> dict:
        """Mark ``task`` of the run ``"success"``, ``"failed"`` or ``"skipped"``,
        with the tasks after it (``downstream``) or before it (``upstream``);
        the run goes on from it, or, finished, moves to its new end at the same
        try. Undoing a success while a task after it waits to start raises
        core's 409 unless ``downstream`` marks them too. A mapped task's mark
        is each instance's, or with ``map_index`` the one instance's."""
        body = {"state": state, "downstream": downstream, "upstream": upstream, "reason": reason}
        if map_index is not None:
            body["map_index"] = _map_index(map_index)
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/tasks/{_esc(task)}/state", body)

    def clear(self, run_id: str, tasks=None, downstream: bool = False, upstream: bool = False,
              only_failed: bool = False, past: bool = False, future: bool = False,
              start: str = "", end: str = "", reason: str = "", run_on_latest: bool = False,
              map_index: Optional[int] = None) -> dict:
        """Give each task selected its next try, with its retries again: the
        ``tasks`` named (every task when none is), with the tasks after or
        before them, only the failed ones, in this run and, with ``past`` or
        ``future``, in the automation's runs with an earlier or later logical
        time (within RFC 3339 ``start`` and ``end``). A cleared run keeps the
        version it ran; ``run_on_latest`` moves it onto the automation's
        current version. Returns ``{"run", "cleared", "other_runs",
        "truncated"}``; a task still going raises core's 409."""
        body = {"tasks": list(tasks or []), "downstream": downstream, "upstream": upstream,
                "only_failed": only_failed, "past": past, "future": future, "reason": reason,
                "run_on_latest": run_on_latest}
        if start:
            body["start"] = start
        if end:
            body["end"] = end
        if map_index is not None:
            # One instance of the one mapped task named.
            body["map_index"] = _map_index(map_index)
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/clear", body)

    def list_assets(self) -> list:
        """The caller's assets: data automations run on (Airflow's assets)."""
        return self._client._do("GET", "/apps/automation/api/assets").get("assets", [])

    def create_asset(self, name: str, uri: str = "", kind: str = "", ref_id: str = "") -> dict:
        """Make an asset: ``kind`` "data" (the default), or "file"/"folder"
        with ``ref_id`` the managed file's or folder's ID, whose writes
        update it. A name the caller has raises core's 409."""
        body = {"name": name}
        for key, value in (("uri", uri), ("kind", kind), ("ref_id", ref_id)):
            if value:
                body[key] = value
        return self._client._do("POST", "/apps/automation/api/assets", body)

    def get_asset(self, asset_id: str) -> dict:
        """The caller's asset with its ``producers`` and ``consumers``."""
        return self._client._do("GET", f"/apps/automation/api/assets/{_esc(asset_id)}")

    def delete_asset(self, asset_id: str) -> None:
        """Delete the asset and its events; one an automation names raises
        core's 409."""
        self._client._do("DELETE", f"/apps/automation/api/assets/{_esc(asset_id)}")

    def emit_asset_event(self, asset_id: str, data: Optional[dict] = None, idempotency_key: str = "") -> dict:
        """Record an update of the asset with ``data`` (a JSON object), keyed
        by ``idempotency_key`` when given: the same key again returns the
        event it made, the key with other data raises core's 409.
        Automations on the asset run on it."""
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else None
        body = {"data": data} if data is not None else {}
        return self._client._do("POST", f"/apps/automation/api/assets/{_esc(asset_id)}/events", body, headers=headers)

    def list_asset_events(self, asset_id: str, before: int = 0, limit: int = 0) -> list:
        """The asset's events, newest first: at most ``limit`` (core's default
        when 0), before the event ``before`` (from the newest when 0)."""
        query = {k: v for k, v in (("before", before), ("limit", limit)) if v > 0}
        path = f"/apps/automation/api/assets/{_esc(asset_id)}/events"
        if query:
            path += "?" + urllib.parse.urlencode(query)
        return self._client._do("GET", path).get("events", [])

    def list_variables(self) -> dict:
        """The caller's variables and the cluster's: ``{"variables": [...],
        "cluster": [...]}``, each ``{"id", "scope", "name", "value",
        "description", ...}``. A task's settings read one as
        ``{{var.<name>}}``: its automation's owner's, else the cluster's of
        that name, when each try starts; one neither has fails the try."""
        return self._client._do("GET", "/apps/automation/api/variables")

    def get_variable(self, variable_id: str) -> dict:
        """A variable of the caller's or the cluster's; another person's
        raises core's 404."""
        return self._client._do("GET", f"/apps/automation/api/variables/{_esc(variable_id)}")

    def set_variable(self, name: str, value: str, description: str = "", cluster: bool = False) -> dict:
        """Make a variable of the caller's, or with ``cluster`` the
        cluster's (admins). A name they have raises core's 409; a name that
        names a secret (password, token, secret, api_key, ...) its 400:
        secrets go in the vault."""
        return self._client._do("POST", _variables_path(cluster),
                                {"name": name, "value": value, "description": description})

    def update_variable(self, variable_id: str, name: str, value: str, description: str = "",
                        cluster: bool = False) -> dict:
        """Rename a variable or change its value or description: the
        caller's, or with ``cluster`` the cluster's (admins)."""
        return self._client._do("PUT", f"{_variables_path(cluster)}/{_esc(variable_id)}",
                                {"name": name, "value": value, "description": description})

    def delete_variable(self, variable_id: str, cluster: bool = False) -> None:
        """Delete a variable of the caller's, or with ``cluster`` the
        cluster's (admins)."""
        self._client._do("DELETE", f"{_variables_path(cluster)}/{_esc(variable_id)}")

    def versions(self, automation_id: str) -> dict:
        """The automation's versions, newest first: ``{"current", "versions":
        [{"id", "version", "created_by", "created_at", "runs"}]}``. Each create
        or edit that changed its DAG or trigger made the next one, and a run
        runs the version it was created on for its whole life."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}/versions")

    def version(self, automation_id: str, version: int) -> dict:
        """One version with its ``dag_config`` and ``trigger_config``: the
        code its runs ran."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}/versions/{int(version)}")

    def diff_versions(self, automation_id: str, from_version: int, to_version: int) -> dict:
        """What changed from one version to another: ``nodes_added``,
        ``nodes_removed``, ``nodes_changed`` (each field's ``path``, ``before``,
        ``after``), ``trigger`` and ``dag`` changes, and ``same``."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}"
                                       f"/versions/{int(from_version)}/diff/{int(to_version)}")

    def export(self, automation_id: str, version: int = 0) -> str:
        """The automation as a YAML document, at ``version`` (0: as it is
        now): what ``import_`` reads."""
        path = f"/apps/automation/api/automations/{_esc(automation_id)}/export"
        if version:
            path += f"?version={int(version)}"
        return self._client._do_text("GET", path)

    def import_(self, document: str) -> dict:
        """Create your automation from a YAML document as ``export`` writes
        it, or update yours of that name (one left unchanged gets no new
        version); returns it at its current ``version``."""
        return _json_loads(self._client._do_text("POST", "/apps/automation/api/automations/import",
                                                 document, "application/yaml"))

    def create_backfill(self, automation_id: str, from_: str, to: str, reprocess: str = "",
                        max_active_runs: Optional[int] = None, reverse: bool = False, conf: Any = None) -> dict:
        """Backfill a range of a periodic automation's schedule: every slot
        from ``from_`` to ``to`` (RFC 3339, both included, ``to`` not in the
        future) that has no run gets one, as the scheduler would have made
        it. ``reprocess`` ``"failed"`` runs again the failed runs of the
        range, ``"completed"`` every one that ended (``"none"`` by default).
        ``max_active_runs`` bounds how many of its runs run at once, beside
        the automation's own (None: core's default, 10; 0: no bound of its
        own); ``reverse`` runs the newest slot first; ``conf`` is some of the
        automation's params, checked against them (core's 400 naming what
        is wrong), stored on every run the backfill makes and on each run it
        reprocesses; with none, new runs take the defaults and reprocessed
        ones keep theirs. Returns the backfill with its ``progress``; a range
        that is not one raises core's 400, a second backfill while one is
        open its 409."""
        body: dict = {"from": from_, "to": to, "reverse": reverse}
        if reprocess:
            body["reprocess"] = reprocess
        if max_active_runs is not None:
            body["max_active_runs"] = max_active_runs
        if conf is not None:
            body["conf"] = conf
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/backfills", body)

    def dry_run_backfill(self, automation_id: str, from_: str, to: str, reprocess: str = "",
                         max_active_runs: Optional[int] = None, reverse: bool = False, conf: Any = None) -> dict:
        """What ``create_backfill`` with these arguments would do, making
        nothing (Airflow's backfill dry run): ``{"slots": [{"logical_time",
        "node", "action": "create" | "reprocess", "run_id"}], "total",
        "skipped", ...}``, the slots in the order its runs would be made.
        Refuses what a backfill refuses, but a backfill already open."""
        body: dict = {"from": from_, "to": to, "reverse": reverse}
        if reprocess:
            body["reprocess"] = reprocess
        if max_active_runs is not None:
            body["max_active_runs"] = max_active_runs
        if conf is not None:
            body["conf"] = conf
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/backfills/dry_run", body)

    def list_backfills(self, automation_id: str) -> list:
        """The automation's newest backfills, each with its state (running,
        paused, cancelled, completed) and progress."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}/backfills") or []

    def get_backfill(self, backfill_id: str) -> dict:
        """A backfill with its state and progress."""
        return self._client._do("GET", f"/apps/automation/api/backfills/{_esc(backfill_id)}")

    def cancel_backfill(self, backfill_id: str) -> dict:
        """Cancel a backfill: no run of it starts after; each not started
        ends, marked failed; each started finishes. One completed raises
        core's 409."""
        return self._client._do("POST", f"/apps/automation/api/backfills/{_esc(backfill_id)}/cancel")

    def pause_backfill(self, backfill_id: str) -> dict:
        """Pause a backfill: no run of it starts until it is unpaused."""
        return self._client._do("POST", f"/apps/automation/api/backfills/{_esc(backfill_id)}/pause")

    def unpause_backfill(self, backfill_id: str) -> dict:
        """Let a paused backfill's runs start again."""
        return self._client._do("POST", f"/apps/automation/api/backfills/{_esc(backfill_id)}/unpause")

    def share(self, automation_id: str, user_id: str, level: str = SHARE_READ) -> dict:
        """Share the automation with ``user_id`` at ``level``: ``"read"``
        sees it, its versions and its runs; ``"write"`` also runs, edits,
        clears and backfills it; ``"admin"`` also shares and deletes it (its
        owner is admin). A run of a shared automation acts as its owner,
        whoever starts it. Replaces a level the person had; returns
        ``{"automation_id", "owner_id", "shares"}``. Takes admin on the
        automation; the cluster's own automations, the owner and unknown
        people raise core's 400."""
        if level not in SHARE_LEVELS:
            raise ValueError(f"a share's level is read, write or admin, not {level!r}")
        if not user_id:
            raise ValueError("a share names the person it is for")
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/shares",
                                {"user_id": user_id, "level": level})

    def share_group(self, automation_id: str, group_id: str, level: str = SHARE_READ) -> dict:
        """Share the automation with the group ``group_id`` at ``level``:
        everyone in it, however deep, for as long as they are in it. A
        person's own grant and their groups' add up (the strongest is
        theirs). Returns the grants, as ``share`` does; an unknown group
        raises core's 400."""
        if level not in SHARE_LEVELS:
            raise ValueError(f"a share's level is read, write or admin, not {level!r}")
        if not group_id:
            raise ValueError("a group share names the group it is for")
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/shares",
                                {"group_id": group_id, "level": level})

    def unshare(self, automation_id: str, user_id: str) -> None:
        """Stop sharing the automation with ``user_id``; none is no error."""
        self._client._do("DELETE", f"/apps/automation/api/automations/{_esc(automation_id)}/shares/{_esc(user_id)}")

    def unshare_group(self, automation_id: str, group_id: str) -> None:
        """Stop sharing the automation with the group ``group_id``; none is
        no error."""
        self._client._do("DELETE", f"/apps/automation/api/automations/{_esc(automation_id)}/shares/groups/{_esc(group_id)}")

    def shares(self, automation_id: str) -> dict:
        """The automation's ``owner_id`` and its ``shares``: each a person's
        (``user_id``, ``email``) or a group's (``group_id``), with its
        ``level``, ``name``, ``created_by`` and ``created_at``. Takes admin
        on the automation."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}/shares")

    def transfer(self, automation_id: str, user_id: str) -> dict:
        """Hand the automation to ``user_id``, who owns it from then on: its
        runs act as them, its grants stay, its webhook is turned off, and
        its previous owner keeps no access unless a grant gives it. Returns
        ``{"automation_id", "owner_id", "previous_owner_id"}``. Its owner
        transfers it, or an admin of the cluster (recorded in the audit
        log, its owner told); anyone else raises core's 403. A person whose
        account makes no automations or who could not save it raises core's
        400, a run or backfill going or a name the new owner has core's
        409."""
        if not user_id:
            raise ValueError("a transfer names the person it goes to")
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/transfer",
                                {"user_id": user_id})

    def list_shared(self) -> list:
        """The automations other people shared with you, each with your
        level on it (``access``)."""
        return (self._client._do("GET", "/apps/automation/api/automations?source=shared") or {}).get("automations") or []

    def get(self, automation_id: str) -> dict:
        """The automation, with your level on it (``access``) and, for an
        admin of the cluster on another person's, ``admin_control``: what
        they open and change is recorded and its owner told."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}")

    def list_everyones(self, away_only: bool = False) -> list:
        """Other people's automations you may read, each with its ``owner``
        (``id``, ``name``, ``email``, ``state``: active, disabled or gone):
        every person's for an admin of the cluster, what is shared with
        anyone else. ``away_only`` keeps those whose owner is disabled or
        gone, for an admin to transfer or delete."""
        path = "/apps/automation/api/automations?source=everyone" + ("&owner=away" if away_only else "")
        return (self._client._do("GET", path) or {}).get("automations") or []

    def enable_webhook(self, automation_id: str) -> dict:
        """Turn the automation's webhook on (yours, with write scope):
        returns its ``url`` and ``secret``, shown this once. One already on
        raises core's 409: rotate it."""
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/webhook")

    def rotate_webhook(self, automation_id: str, expire_previous: bool = False) -> dict:
        """Give the webhook a new ``secret``, shown this once. Requests
        signed with the old one are still accepted until the answer's
        ``previous_secret_expires_at`` (core's webhook_rotation_overlap), so
        senders can move to the new one; ``expire_previous`` refuses the old
        one at once (a secret that leaked). One that is off raises core's
        409."""
        return self._client._do("POST", f"/apps/automation/api/automations/{_esc(automation_id)}/webhook/rotate",
                                {"expire_previous": bool(expire_previous)})

    def disable_webhook(self, automation_id: str) -> None:
        """Turn the webhook off: its secrets are deleted and every request
        to its url is refused."""
        self._client._do("DELETE", f"/apps/automation/api/automations/{_esc(automation_id)}/webhook")

    def webhook(self, automation_id: str) -> dict:
        """The webhook: ``enabled``, its ``url`` and, while a rotated-out
        secret is still accepted, ``previous_secret_expires_at``; never a
        secret."""
        return self._client._do("GET", f"/apps/automation/api/automations/{_esc(automation_id)}/webhook")

    def respond(self, run_id: str, task: str, chosen: list, params: Optional[dict] = None) -> dict:
        """Answer ``task``'s approval in the run, through any node: the
        options ``chosen`` (one unless it is multiple) and its form's
        ``params``. Returns ``{"run_id", "task_id", "try", "output"}``, the
        output being ``{"chosen", "params", "responded_by", "responded_at",
        "timedout", "follow"}``. Only a user it is assigned to, or the run's
        owner, may answer (core's 403); an answer it refuses raises its 400;
        one already answered (the first answer wins) or no longer waiting its
        409."""
        body: dict = {"chosen": list(chosen)}
        if params is not None:
            body["params"] = params
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/tasks/{_esc(task)}/respond", body)

    def list_pending_approvals(self) -> list:
        """The approvals waiting for your answer, across automations, oldest
        first: each ``run_id``, ``task_id``, ``try``, ``automation_name``,
        ``subject``, ``body``, ``options``, ``multiple``, ``params``,
        ``assigned_users``, ``defaults``, ``deadline``."""
        return self._client._do("GET", "/apps/automation/api/approvals").get("approvals") or []

    def publish_result(self, run_id: str, status: str = "completed", result: Any = None, error: str = "",
                       idempotency_key: str = ""):
        """Signal async job completion. Called from inside the background job.
        ``result`` is any JSON value (dict, list, str, number). ``idempotency_key``
        (the call's Idempotency-Key header) restricts the completion to the try
        that call was."""
        payload = {"status": status, "result": {} if result is None else result, "error": error}
        if idempotency_key:
            payload["idempotency_key"] = idempotency_key
        return self._client._do("POST", f"/apps/automation/api/runs/{_esc(run_id)}/complete", payload)

    def _job_automation(self, source) -> "AutomationClient":
        """This client acting with the token core sent with the call (a
        request, or its headers) when it is a job's token, minted for the try
        the call is: it lasts as long as that try, a job of days included,
        and completes it. Any other call is completed with the app's own
        token."""
        job = self._client.for_job(source)
        if job is self._client:
            return self
        return job.automation()

    def run_async(self, run_id_or_request, work) -> bool:
        """Run ``work`` in a background thread and publish its result back to the
        automation run when done. ``work`` is a zero-arg callable returning any
        JSON value (dict, list, str, number) or None; core times the run itself.
        Returns True if the call belongs to a run (so the handler should respond
        202 immediately), False otherwise — mirroring the Go RunAsync
        fire-and-202 pattern.

        Pass the incoming request (anything with ``.headers``) or its headers
        (any mapping; names match case-insensitively): the run comes from
        ``AUTOMATION_RUN_ID_HEADER`` and the Idempotency-Key is echoed in the
        completion. A run ID string also works, without the key.
        """
        run_id, key = _run_and_key(run_id_or_request)
        if not run_id:
            return False
        completer = self._job_automation(run_id_or_request)

        import threading

        def _run():
            status, error, result = "completed", "", None
            try:
                result = work()
            except Exception as exc:  # noqa: BLE001 - report failure to the run
                status, error = "failed", str(exc)
            completer.publish_result(run_id, status, result, error, idempotency_key=key)

        threading.Thread(target=_run, daemon=True).start()
        return True

    def wait_for_run(self, run_id: str, timeout: float = 3600) -> dict:
        """Return the run once it has finished, without polling it.

        Asks core's wait for the run, a long poll any node answers from the
        committed run: at once when the run has finished, else as soon as a
        commit ends it, or after core's hold that it has not, when it asks
        again. It depends on nothing being published: a node that records
        the run's end and dies before telling anyone still leaves the end
        committed. A core that cannot answer yet (503, or its process not
        there) is waited for (wait_ready) and asked again; a ready node's
        503 (its store cannot take the call now) after its Retry-After,
        within the timeout. A run that does not exist, or is not the
        caller's, raises core's APIError; the wait raises TimeoutError after
        timeout seconds.
        """
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Timeout waiting for run {run_id}")
            hold = min(_RUN_WAIT_HOLD, remaining)
            query = urllib.parse.urlencode({"timeout": f"{hold:.3f}s"})
            try:
                answer = self._client._do("GET", f"/apps/automation/api/runs/{_esc(run_id)}/wait?{query}",
                                          timeout=hold + 30)
            except (APIError, OSError) as e:
                if not _not_ready(e):
                    raise
                stop = threading.Event()
                timer = threading.Timer(remaining, stop.set)
                timer.start()
                try:
                    if not self._client._wait_to_ask_again(e, stop):
                        raise TimeoutError(f"Timeout waiting for run {run_id}") from None
                finally:
                    timer.cancel()
                continue
            if answer.get("finished"):
                return answer["run"]


class PubSubWS:
    """WebSocket pub/sub client with automatic reconnection.

    Provides real-time message delivery with exponential backoff reconnect.
    Re-subscribes to all channels after reconnect. Cursor-based delivery
    ensures no missed messages.

    Apps get one from ``CacheRef.subscribe``/``watch``/``watch_latest``,
    which build its URL from the client's.

    Example::

        def on_msg(msg):
            print(f"seq={msg['seq']} value={msg['value']}")

        ws = LocalitasClient.default().cache("my-cache").subscribe("events", "consumer-1", on_msg)
        ws.publish("events", '{"type":"test"}')
        # ... later
        ws.close()
    """

    def __init__(self, url: str, token: str = "",
                 reconnect_interval: float = 2.0,
                 max_reconnect_interval: float = 30.0,
                 batch_size: int = 50):
        import threading
        self._url = url
        self._token = token
        self._reconnect_interval = reconnect_interval
        self._max_reconnect_interval = max_reconnect_interval
        self._batch_size = batch_size
        self._ws = None
        self._subscriptions: dict[str, dict] = {}
        self._listeners: dict[str, list] = {}
        self._reconnect_attempts = 0
        self._intentional_close = False
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self.connect()

    def connect(self):
        """Connect to the WebSocket server. Called automatically on construction."""
        import websocket
        import threading

        url = self._url
        if self._token:
            sep = "&" if "?" in url else "?"
            url += f"{sep}token={urllib.parse.quote(self._token)}"

        header = []
        if self._token:
            header.append(f"Authorization: Bearer {self._token}")

        self._ws = websocket.WebSocketApp(
            url,
            header=header,
            on_open=self._on_open,
            on_message=self._on_message,
            on_close=self._on_close,
            on_error=self._on_error,
        )
        self._thread = threading.Thread(target=self._ws.run_forever, daemon=True)
        self._thread.start()

    def close(self):
        """Disconnect. Does not auto-reconnect."""
        self._intentional_close = True
        if self._ws:
            self._ws.close()
            self._ws = None

    def subscribe(self, channel: str, consumer: str, callback):
        """Subscribe to a channel with a callback for each message.

        Args:
            channel: Channel name.
            consumer: Consumer ID for cursor tracking.
            callback: Called with dict containing seq, value, channel.
        """
        self._start(channel, {"consumer": consumer, "callback": callback})

    def watch(self, channel: str, after_seq: int, callback):
        """Call ``callback`` with each message published to ``channel`` after
        ``after_seq``, as the server's node applies it. A watch keeps no cursor
        and asks the cluster for nothing. To miss nothing a later action
        publishes, note ``PubSubRef.last_seq()`` before the action and watch
        after it. A reconnect resumes after the last message delivered."""
        self._start(channel, {"callback": callback, "watch": True,
                              "after": after_seq, "from_latest": False})

    def watch_latest(self, channel: str, callback):
        """``watch`` from the channel's newest message when the watch starts."""
        self._start(channel, {"callback": callback, "watch": True,
                              "after": 0, "from_latest": True})

    def _start(self, channel: str, sub: dict):
        with self._lock:
            self._subscriptions[channel] = sub
        self._send(self._request(channel, sub))

    def _request(self, channel: str, sub: dict) -> dict:
        count = self._batch_size
        if not sub.get("watch"):
            return {"action": "subscribe", "channel": channel, "consumer": sub["consumer"], "count": count}
        if sub["from_latest"]:
            return {"action": "watch", "channel": channel, "from_latest": True, "count": count}
        return {"action": "watch", "channel": channel, "seq": sub["after"], "count": count}

    def unsubscribe(self, channel: str):
        """Unsubscribe from a channel."""
        with self._lock:
            self._subscriptions.pop(channel, None)
        self._send({"action": "unsubscribe", "channel": channel})

    def publish(self, channel: str, value: str,
                max_size: int = 0, max_age_seconds: int = 0):
        """Publish a message to a channel. The message is text: bytes, or a
        str with a lone surrogate, raise NotTextError before it is sent."""
        _texts("a message", [channel, value])
        msg: dict[str, Any] = {"action": "publish", "channel": channel, "value": value}
        if max_size > 0:
            msg["max_size"] = max_size
        if max_age_seconds > 0:
            msg["max_age_seconds"] = max_age_seconds
        self._send(msg)

    def ack(self, channel: str, group: str, seq: int):
        """Acknowledge a consumer group message."""
        self._send({"action": "ack", "channel": channel, "group": group, "seq": seq})

    def on(self, event: str, callback):
        """Register an event listener.

        Events: connected, disconnected, error, reconnecting, and signed_out
        (with ``code`` and ``reason``) when core closes the socket because
        the session or token it was opened with has ended
        (``CLOSE_SIGNED_OUT``): the client does not connect again.
        """
        with self._lock:
            self._listeners.setdefault(event, []).append(callback)

    def _send(self, data: dict):
        if self._ws and self._ws.sock and self._ws.sock.connected:
            self._ws.send(json.dumps(data))

    def _emit(self, event: str, data=None):
        with self._lock:
            cbs = list(self._listeners.get(event, []))
        for cb in cbs:
            cb(data)

    def _on_open(self, ws):
        self._reconnect_attempts = 0
        self._emit("connected")
        with self._lock:
            subs = dict(self._subscriptions)
        for channel, sub in subs.items():
            self._send(self._request(channel, sub))

    def _on_message(self, ws, message: str):
        try:
            msg = json.loads(message)
        except json.JSONDecodeError:
            return
        # The server's greeting is the socket opening, already emitted as
        # "connected": a second one would run connect handlers twice.
        if msg.get("type") != "connected":
            self._emit(msg.get("type", ""), msg)
        if msg.get("type") == "subscribed" and msg.get("channel"):
            with self._lock:
                sub = self._subscriptions.get(msg["channel"])
                if sub and sub.get("watch") and sub["from_latest"]:
                    sub["after"], sub["from_latest"] = msg.get("seq", 0), False
        if msg.get("type") == "message" and msg.get("channel"):
            with self._lock:
                sub = self._subscriptions.get(msg["channel"])
                if sub and sub.get("watch"):
                    # A resumed watch may resend what came before the drop.
                    if msg.get("seq", 0) <= sub["after"]:
                        return
                    sub["after"] = msg.get("seq", 0)
            if sub and sub.get("callback"):
                sub["callback"]({"seq": msg.get("seq"), "value": msg.get("value"),
                                  "channel": msg["channel"]})

    def _on_close(self, ws, close_status_code=None, close_msg=None):
        if close_status_code == CLOSE_SIGNED_OUT:
            # The session or token it was opened with has ended: connecting
            # again would be refused for as long as it tried.
            self._intentional_close = True
            self._emit("signed_out", {"code": close_status_code, "reason": close_msg or ""})
        self._emit("disconnected")
        if not self._intentional_close:
            self._reconnect()

    def _on_error(self, ws, error):
        self._emit("error", error)

    def _reconnect(self):
        import threading
        self._reconnect_attempts += 1
        delay = min(
            self._reconnect_interval * (1.5 ** (self._reconnect_attempts - 1)),
            self._max_reconnect_interval,
        )
        if delay >= self._max_reconnect_interval:
            self._reconnect_attempts = 0
        self._emit("reconnecting", {"attempt": self._reconnect_attempts, "delay": delay})
        timer = threading.Timer(delay, self.connect)
        timer.daemon = True
        timer.start()
