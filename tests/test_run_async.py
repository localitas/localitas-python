"""run_async echoes the Idempotency-Key core put on an async call into the
completion it posts, so core restricts the completion to that try; the
run-ID-only form posts none."""

import base64
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import Request, urlopen

from localitas_client import AUTOMATION_RUN_ID_HEADER, LocalitasClient, scope
from localitas_client import _ed25519
from tests.local_core import LocalCore

COMPLETE = "POST /apps/automation/api/runs/r1/complete"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _sign(seed, claims):
    """Sign claims as core does, with the Ed25519 key of seed."""
    claims = dict(claims, kid=scope.ed25519_key_id(_ed25519.public_key(seed)))
    payload = _b64(json.dumps(claims).encode())
    return payload + "." + _b64(_ed25519.sign(seed, payload.encode()))


class TestRunAsync(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({COMPLETE: (200, {"ok": True})})
        self.addCleanup(self.core.close)
        self.automation = LocalitasClient(self.core.url, "lt_app").automation()

    def completion(self):
        call = self.core.next_call()
        self.assertEqual(f"{call.method} {call.path}", COMPLETE)
        return call.body

    def test_echoes_the_key_of_the_request_it_serves(self):
        automation = self.automation

        class App(BaseHTTPRequestHandler):
            def do_POST(self):
                started = automation.run_async(self, lambda: {"synced": 3})
                self.send_response(202 if started else 200)
                self.end_headers()

            def log_message(self, *args):
                pass

        app = HTTPServer(("127.0.0.1", 0), App)
        threading.Thread(target=app.serve_forever, daemon=True).start()
        self.addCleanup(app.server_close)
        self.addCleanup(app.shutdown)

        req = Request(f"http://127.0.0.1:{app.server_address[1]}/api/sync", data=b"{}", method="POST",
                      headers={AUTOMATION_RUN_ID_HEADER: "r1", "Idempotency-Key": "r1/fetch/2"})
        with urlopen(req, timeout=5) as resp:
            self.assertEqual(resp.status, 202)
        body = self.completion()
        self.assertEqual(body["idempotency_key"], "r1/fetch/2")
        self.assertEqual((body["status"], body["result"]["synced"]), ("completed", 3))

    def test_completes_with_the_jobs_own_token(self):
        """A job's completion is made with the token core sent the job, minted
        for its try and lasting as long as the try (a job of days included);
        a call with any other token is completed with the app's own."""
        seed = bytes([7]) * 32
        scope.set_identity_public_keys(_b64(_ed25519.public_key(seed)))
        self.addCleanup(scope.reset_identity_public_keys)
        now = int(time.time())
        job = _sign(seed, {"sys": True, "permission": "admin", "run": "r1", "try": "r1/import/1", "iat": now, "exp": now + 3600})
        person = _sign(seed, {"user_id": "u1", "email": "a@b.c", "permission": "write", "iat": now, "exp": now + 300})
        for sent, completes_with in ((job, job), (person, "lt_app"), ("", "lt_app")):
            headers = {AUTOMATION_RUN_ID_HEADER: "r1", "Idempotency-Key": "r1/import/1"}
            if sent:
                headers["Authorization"] = "Bearer " + sent
            self.assertTrue(self.automation.run_async(headers, lambda: None))
            call = self.core.next_call()
            self.assertEqual(call.headers.get("authorization"), "Bearer " + completes_with)

    def test_the_work_calls_core_with_the_jobs_token(self):
        """The work of a job core called makes its calls with the job's token,
        through for_job, so a role given to that job is what the work gets;
        a call that is not a job's works with the app's own token."""
        self.core.routes["GET /api/users"] = (200, {"users": []})
        seed = bytes([7]) * 32
        scope.set_identity_public_keys(_b64(_ed25519.public_key(seed)))
        self.addCleanup(scope.reset_identity_public_keys)
        now = int(time.time())
        job = _sign(seed, {"sys": True, "permission": "admin", "run": "r1", "try": "r1/sync/1", "iat": now, "exp": now + 3600})
        person = _sign(seed, {"user_id": "u1", "email": "a@b.c", "permission": "write", "iat": now, "exp": now + 300})
        app = LocalitasClient(self.core.url, "lt_app")
        for sent, calls_with in ((job, job), (person, "lt_app"), ("", "lt_app")):
            headers = {AUTOMATION_RUN_ID_HEADER: "r1", "Idempotency-Key": "r1/sync/1"}
            if sent:
                headers["Authorization"] = "Bearer " + sent
            job_client = app.for_job(headers)
            self.assertTrue(app.automation().run_async(headers, lambda: job_client.list_users()))
            calls = [self.core.next_call(), self.core.next_call()]
            users = [c for c in calls if c.path == "/api/users"]
            self.assertEqual(len(users), 1, calls)
            self.assertEqual(users[0].headers.get("authorization"), "Bearer " + calls_with)

    def test_is_refused_tells_a_refusal_from_a_failure(self):
        """Core refusing a request is no reason to ask again; core failing,
        or being too busy, is."""
        from localitas_client import APIError, is_refused

        for status, want in ((403, True), (400, True), (404, True), (429, False), (408, False), (503, False)):
            self.assertEqual(is_refused(APIError("GET", "/x", status, "")), want, status)
        self.assertFalse(is_refused(OSError("connection refused")))

    def test_reads_a_plain_dict_case_insensitively(self):
        headers = {"localitas-automation-run-id": "r1", "idempotency-key": "r1/report/1"}
        self.assertTrue(self.automation.run_async(headers, lambda: None))
        self.assertEqual(self.completion()["idempotency_key"], "r1/report/1")

    def test_run_id_alone_posts_no_key(self):
        self.assertTrue(self.automation.run_async("r1", lambda: None))
        self.assertNotIn("idempotency_key", self.completion())

    def test_headers_without_a_run_are_not_async(self):
        self.assertFalse(self.automation.run_async({"Idempotency-Key": "x"}, lambda: None))
        self.assertFalse(self.automation.run_async("", lambda: None))
        self.assertTrue(self.core.calls.empty())

    def test_publishes_a_list_result(self):
        self.assertTrue(self.automation.run_async("r1", lambda: ["inbox", "sent"]))
        self.assertEqual(self.completion(), {"status": "completed", "result": ["inbox", "sent"], "error": ""})

    def test_publish_result_keeps_an_empty_list(self):
        self.automation.publish_result("r1", "completed", [], "")
        self.assertEqual(self.completion(), {"status": "completed", "result": [], "error": ""})

    def test_publish_result_sends_the_key_when_given(self):
        self.automation.publish_result("r1", "failed", None, "boom", idempotency_key="r1/fetch/1")
        self.assertEqual(self.completion(), {"status": "failed", "result": {}, "error": "boom",
                                             "idempotency_key": "r1/fetch/1"})


if __name__ == "__main__":
    unittest.main()
