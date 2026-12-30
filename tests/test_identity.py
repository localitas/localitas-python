"""Identity tokens: core's Ed25519 signature, expiry, refusing legacy tokens,
and clients refreshing the token they act with."""

import base64
import calendar
import hashlib
import hmac
import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from contextlib import contextmanager

from localitas_client import LocalitasClient, scope
from localitas_client import _ed25519
from localitas_client import client as client_module

# What core signs at T0 under the Ed25519 seed of 32 bytes of 7; core's
# internal/auth golden test pins the same strings.
GOLDEN_PUBLIC_KEY = "6kpsY-KcUgq-9VB7Ey7F-ZVHdq6-vnuSQh7qaRRG0iw"
GOLDEN_TOKEN = "eyJlbWFpbCI6ImFsaWNlQHRlc3QubG9jYWwiLCJuYW1lIjoiQWxpY2UiLCJ1c2VyX2lkIjoidTEiLCJwZXJtaXNzaW9uIjoid3JpdGUiLCJpYXQiOjE3OTIyMzg0MDAsImV4cCI6MTc5MjIzODcwMCwibWF4IjoxNzkyMzI0ODAwLCJraWQiOiJlZDI1NTE5LV9vRXNFdk9yVE9hcyJ9.C8hu4KQIKHVrA_NyuOnESy33xUYWVqZWDyrONgSpvaTPxCU_aa7xf1N9POyND7eOnwGTh0Pffo71Y-mB3yO9Dg"
LEGACY_GOLDEN_TOKEN = "eyJlbWFpbCI6ImFsaWNlQHRlc3QubG9jYWwiLCJuYW1lIjoiQWxpY2UiLCJ1c2VyX2lkIjoidTEiLCJwZXJtaXNzaW9uIjoid3JpdGUifQ.qpBZu3EVKLK3lKw_8Y2WD_VP9nCqx849D30L0r9fo5Y"
TEST_API_TOKEN = "lt_test_cluster_token"
T0 = calendar.timegm((2026, 10, 17, 12, 0, 0))
SEED = bytes([7]) * 32


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def sign_ed25519(seed, claims):
    pub = _ed25519.public_key(seed)
    claims = dict(claims, kid=scope.ed25519_key_id(pub))
    payload = b64(json.dumps(claims).encode())
    return payload + "." + b64(_ed25519.sign(seed, payload.encode()))


def sign_hmac(api_token, claims):
    """Sign claims exactly as core signed legacy identity tokens: the
    base64url HMAC-SHA256 of the payload under base64std(sha256(domain:api_token))."""
    payload = b64(json.dumps(claims).encode())
    key = base64.standard_b64encode(hashlib.sha256(f"localitas-internal-token-v1:{api_token}".encode()).digest())
    return payload + "." + b64(hmac.new(key, payload.encode(), hashlib.sha256).digest())


@contextmanager
def environment(**values):
    saved = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


@contextmanager
def clock_at(t):
    saved = client_module._now
    client_module._now = lambda: t
    try:
        yield
    finally:
        client_module._now = saved


def fresh(now, ttl=300):
    return {"user_id": "u1", "email": "alice@test.local", "permission": "write", "iat": now, "exp": now + ttl, "max": now + 86400}


def legacy_tokens(now):
    return {
        "core's legacy golden token, no exp": LEGACY_GOLDEN_TOKEN,
        "hmac with exp": sign_hmac(TEST_API_TOKEN, fresh(now)),
        "hmac with kid hmac": sign_hmac(TEST_API_TOKEN, dict(fresh(now), kid="hmac")),
    }


class IdentityTestCase(unittest.TestCase):
    def setUp(self):
        scope.set_identity_public_keys(GOLDEN_PUBLIC_KEY)

    def tearDown(self):
        scope.set_identity_public_keys(GOLDEN_PUBLIC_KEY)

    def assertRefused(self, token, now):
        with self.assertRaisesRegex(ValueError, "no longer accepted"):
            scope.parse_bearer_token(token, now=now)
        self.assertEqual(scope.identity_from_auth_header(f"Bearer {token}"), {})
        with self.assertRaises(PermissionError):
            scope.require_scope(f"Bearer {token}", scope.SCOPE_READ)


class TestEd25519(unittest.TestCase):
    def test_rfc8032_vector(self):
        seed = bytes.fromhex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
        self.assertEqual(_ed25519.public_key(seed).hex(), "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
        sig = _ed25519.sign(seed, b"")
        self.assertTrue(_ed25519._verify_pure(_ed25519.public_key(seed), b"", sig))
        self.assertFalse(_ed25519._verify_pure(_ed25519.public_key(seed), b"x", sig))


class TestIdentityTokens(IdentityTestCase):
    def test_verifies_core_ed25519_token(self):
        claims = scope.parse_bearer_token(GOLDEN_TOKEN, now=T0)
        self.assertEqual((claims["user_id"], claims["permission"], claims["exp"]), ("u1", "write", T0 + 300))

    def test_rejects_expired_tokens(self):
        scope.parse_bearer_token(GOLDEN_TOKEN, now=T0 + 300 + 119)
        with self.assertRaisesRegex(ValueError, "expired"):
            scope.parse_bearer_token(GOLDEN_TOKEN, now=T0 + 300 + 121)

    def test_an_app_whose_clock_is_behind_takes_cores_token(self):
        # A container's clock stops while its Mac sleeps and is behind for a
        # while after it wakes: a token core just minted then looks issued
        # in the future. It is core's all the same; only expiry ends it.
        for behind in (121, 15 * 60, 9 * 3600):
            claims = scope.parse_bearer_token(GOLDEN_TOKEN, now=T0 - behind)
            self.assertEqual(claims["user_id"], "u1")

    def test_rejects_another_clusters_key(self):
        with self.assertRaises(ValueError):
            scope.parse_bearer_token(sign_ed25519(bytes(32), fresh(T0)), now=T0)

    def test_refuses_hmac_tokens_even_when_legacy_is_asked_for(self):
        with environment(LOCALITAS_API_TOKEN=TEST_API_TOKEN, LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS="true"):
            for name, token in legacy_tokens(T0).items():
                with self.subTest(name):
                    self.assertRefused(token, T0)
            scope.parse_bearer_token(GOLDEN_TOKEN, now=T0)

    def test_refuses_an_ed25519_token_without_expiry(self):
        no_exp = {"user_id": "u1", "email": "alice@test.local", "permission": "write", "iat": T0}
        with environment(LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS="true"):
            self.assertRefused(sign_ed25519(SEED, no_exp), T0)

    def test_public_key_from_environment(self):
        with environment(LOCALITAS_IDENTITY_PUBLIC_KEY=GOLDEN_PUBLIC_KEY, LOCALITAS_API_TOKEN=TEST_API_TOKEN, LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS="true"):
            scope.reset_identity_public_keys()
            scope.parse_bearer_token(GOLDEN_TOKEN, now=T0)
            self.assertRefused(LEGACY_GOLDEN_TOKEN, T0)


THIS_APP = "app_0123456789abcdef0123456789abcdef"
OTHER_APP = "app_fedcba9876543210fedcba9876543210"


class TestAddressedToThisApp(IdentityTestCase):
    """Core addresses each identity it hands an app to that app's ID
    (LOCALITAS_APP_ID): an app takes only those, so another app cannot pass
    it one it was handed, as core's word or as the person's."""

    def header(self, **claims):
        import time
        now = int(time.time())
        return "Bearer " + sign_ed25519(SEED, dict(claims, iat=now, exp=now + 300))

    def test_takes_only_tokens_addressed_to_it(self):
        with environment(LOCALITAS_APP_ID=THIS_APP):
            for claims, taken in (
                ({"sys": True, "aud": "app:" + THIS_APP}, True),
                ({"sys": True, "aud": "app:" + OTHER_APP}, False),
                ({"sys": True, "aud": "ext-app"}, False),
                ({"user_id": "u1", "permission": "read", "aud": "app:" + THIS_APP}, True),
                ({"user_id": "u1", "permission": "read", "aud": "app:" + OTHER_APP}, False),
            ):
                got = scope.identity_from_auth_header(self.header(**claims))
                self.assertEqual(bool(got), taken, claims)
                if not taken:
                    with self.assertRaises(PermissionError):
                        scope.require_scope(self.header(**claims), scope.SCOPE_READ)

    def test_an_app_that_does_not_know_its_id_takes_any(self):
        with environment(LOCALITAS_APP_ID=""):
            self.assertTrue(scope.identity_from_auth_header(self.header(sys=True, aud="app:" + OTHER_APP)))


class TestAnotherAppCalls(IdentityTestCase):
    """Another app's job calls this app through core, which tells this app
    which app calls and at what level its roles let it: no person, and not
    core."""

    def header(self, **claims):
        import time
        now = int(time.time())
        return "Bearer " + sign_ed25519(SEED, dict(claims, iat=now, exp=now + 300, aud="app:" + THIS_APP))

    def test_another_app_reaches_this_one_at_its_level(self):
        with environment(LOCALITAS_APP_ID=THIS_APP):
            claims = scope.require_scope(self.header(app=OTHER_APP, job="scan-attachments", permission="write"), scope.SCOPE_WRITE)
            self.assertEqual(scope.caller_app(claims), OTHER_APP)
            self.assertFalse(claims.get("user_id"))
            self.assertFalse(claims.get("sys"))
            with self.assertRaises(PermissionError):
                scope.require_scope(self.header(app=OTHER_APP, permission="read"), scope.SCOPE_WRITE)
            person = scope.require_scope(self.header(user_id="u1", permission="read", app=OTHER_APP), scope.SCOPE_READ)
            self.assertEqual(scope.caller_app(person), "")


class _Core(BaseHTTPRequestHandler):
    """Stands in for core: serves the identity public key and refreshes."""
    seen = []
    asked_key_with = []
    refreshes = []
    refreshed_token = ""

    def log_message(self, *args):
        pass

    def _send(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/api/auth/identity/public-key":
            _Core.asked_key_with.append(self.headers.get("Authorization"))
            self._send({"alg": "EdDSA", "public_key": GOLDEN_PUBLIC_KEY, "accept_legacy": True})
            return
        _Core.seen.append(self.headers.get("Authorization"))
        self._send([])

    def do_POST(self):
        if self.path == "/api/auth/identity/refresh":
            _Core.refreshes.append(self.headers.get("Authorization"))
            self._send({"token": _Core.refreshed_token})
            return
        self._send({})


class TestWithCore(IdentityTestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), _Core)
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        super().setUp()
        _Core.seen, _Core.asked_key_with, _Core.refreshes = [], [], []

    def test_fetches_the_public_key_from_core(self):
        with environment(CORE_URL=self.url, LOCALITAS_API_TOKEN=TEST_API_TOKEN, LOCALITAS_IDENTITY_PUBLIC_KEY="", LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS=""):
            scope.reset_identity_public_keys()
            scope.parse_bearer_token(GOLDEN_TOKEN, now=T0)
            self.assertEqual(_Core.asked_key_with, [f"Bearer {TEST_API_TOKEN}"])

    def test_refuses_hmac_tokens_when_core_says_accept_legacy(self):
        with environment(CORE_URL=self.url, LOCALITAS_API_TOKEN=TEST_API_TOKEN, LOCALITAS_IDENTITY_PUBLIC_KEY="", LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS=""):
            scope.reset_identity_public_keys()
            scope.parse_bearer_token(GOLDEN_TOKEN, now=T0)
            for name, token in legacy_tokens(T0).items():
                with self.subTest(name):
                    self.assertRefused(token, T0)

    def test_client_refreshes_an_identity_token_near_expiry(self):
        original = sign_ed25519(SEED, fresh(T0))
        _Core.refreshed_token = sign_ed25519(SEED, fresh(T0 + 270))
        client = LocalitasClient(self.url, original)
        with clock_at(T0):
            client.list_databases()
        with clock_at(T0 + 270):
            client.list_databases()
        self.assertEqual(_Core.refreshes, [f"Bearer {original}"])
        self.assertEqual(_Core.seen, [f"Bearer {original}", f"Bearer {_Core.refreshed_token}"])


class TestNoIdentityKey(unittest.TestCase):
    """An app holding no public key of core's (no LOCALITAS_IDENTITY_PUBLIC_KEY,
    none fetched from core) cannot verify any token: that is the app's
    misconfiguration, a 503 naming what it lacks, not the caller's bad token
    (an empty identity, answered 401). The app logs it once until a token
    verifies again, and neither says nor logs a secret."""

    def setUp(self):
        self.addCleanup(scope.set_identity_public_keys, GOLDEN_PUBLIC_KEY)

    def keyless(self):
        scope.set_identity_public_keys()

    def test_no_key_is_the_apps_misconfiguration(self):
        good = f"Bearer {sign_ed25519(SEED, fresh(T0, ttl=10**9))}"
        scope.set_identity_public_keys(GOLDEN_PUBLIC_KEY)
        self.assertEqual(scope.identity_from_auth_header(good)["user_id"], "u1")
        self.keyless()
        with environment(LOCALITAS_API_TOKEN=TEST_API_TOKEN), self.assertLogs("localitas_client", level="ERROR") as logs:
            for _ in range(3):
                for call in (lambda: scope.identity_from_auth_header(good), lambda: scope.require_scope(good, scope.SCOPE_READ)):
                    with self.assertRaises(scope.NoIdentityKeyError) as caught:
                        call()
                    self.assertEqual(caught.exception.status, 503)
                    self.assertIn("LOCALITAS_IDENTITY_PUBLIC_KEY", str(caught.exception))
                    self.assertNotIn(TEST_API_TOKEN, str(caught.exception))
                    self.assertNotIsInstance(caught.exception, PermissionError)
        self.assertEqual(len(logs.records), 1, logs.output)
        self.assertIn("LOCALITAS_IDENTITY_PUBLIC_KEY", logs.output[0])
        self.assertNotIn(TEST_API_TOKEN, logs.output[0])

        scope.set_identity_public_keys(GOLDEN_PUBLIC_KEY)
        self.assertEqual(scope.identity_from_auth_header(good)["user_id"], "u1")
        forged = f"Bearer {sign_ed25519(bytes([9]) * 32, fresh(T0, ttl=10**9))}"
        self.assertEqual(scope.identity_from_auth_header(forged), {})
        with self.assertRaises(PermissionError):
            scope.require_scope(forged, scope.SCOPE_READ)
        self.keyless()
        with self.assertLogs("localitas_client", level="ERROR") as again:
            with self.assertRaises(scope.NoIdentityKeyError):
                scope.identity_from_auth_header(good)
        self.assertEqual(len(again.records), 1)

    def test_no_token_and_a_legacy_token_stay_an_empty_identity(self):
        self.keyless()
        self.assertEqual(scope.identity_from_auth_header(""), {})
        self.assertEqual(scope.identity_from_auth_header(f"Bearer {LEGACY_GOLDEN_TOKEN}"), {})


if __name__ == "__main__":
    unittest.main()
