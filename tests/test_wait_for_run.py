"""AutomationClient.wait_for_run against a real local HTTP server standing in
for core's run wait long poll and its readiness endpoint."""
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from urllib.parse import parse_qs

from localitas_client import LocalitasClient
from localitas_client.client import APIError, _retry_after
from tests.local_core import LocalCore

WAIT = "GET /apps/automation/api/runs/run_1/wait"


def _seconds(duration: str) -> float:
    return float(duration[:-1]) if duration.endswith("s") else 0.0


class Answers:
    """Each question gets the next answer, in order."""

    def __init__(self, *answers):
        self.lock = threading.Lock()
        self.answers = list(answers)
        self.asks = []

    def __call__(self, call):
        with self.lock:
            self.asks.append(parse_qs(call.query))
            return self.answers[len(self.asks) - 1]


def wait_answer(finished: bool, status: str):
    return 200, {"finished": finished, "run": {"id": "run_1", "status": status}}


class WaitForRunTest(unittest.TestCase):
    def serve(self, routes):
        core = LocalCore(routes)
        self.addCleanup(core.close)
        return LocalitasClient(base_url=core.url, token="t")

    def test_asks_again_until_core_answers_the_run_finished(self):
        answers = Answers(wait_answer(False, "queued"), wait_answer(False, "running"), wait_answer(True, "completed"))
        client = self.serve({WAIT: answers})
        run = client.automation().wait_for_run("run_1", timeout=10)
        self.assertEqual(run, {"id": "run_1", "status": "completed"})
        self.assertEqual(len(answers.asks), 3)
        for q in answers.asks:
            hold = _seconds(q["timeout"][0])
            self.assertTrue(0 < hold <= 25, f"asked with timeout {q['timeout'][0]}")

    def test_a_not_ready_core_is_waited_for_then_asked_again(self):
        answers = Answers((503, {"error": "node not ready: serving"}), wait_answer(True, "failed"))
        ready = Answers((200, {"phase": "ready", "want": "ready", "ready": True}))
        client = self.serve({WAIT: answers, "GET /api/system/ready": ready})
        run = client.automation().wait_for_run("run_1", timeout=10)
        self.assertEqual(run["status"], "failed")
        self.assertEqual(len(ready.asks), 1)

    def test_a_ready_nodes_503_is_asked_again_after_its_retry_after(self):
        # A ready node that answers 503 (its store cannot take the call now:
        # no leader, a shard moving) is asked again after its Retry-After:
        # its readiness answers ready at once, so wait_for_run used to ask
        # again at once, refused as fast as the node answered.
        unavailable = (503, {"error": "Failed to read run: no leader yet"}, {"Retry-After": "1"})
        answers = Answers(unavailable, unavailable, wait_answer(True, "completed"))
        times = []

        def timed(call):
            times.append(time.monotonic())
            return answers(call)

        ready = (200, {"phase": "ready", "want": "ready", "ready": True})
        client = self.serve({WAIT: timed, "GET /api/system/ready": ready})
        run = client.automation().wait_for_run("run_1", timeout=30)
        self.assertEqual(run["status"], "completed")
        self.assertEqual(len(times), 3)
        for i in range(1, len(times)):
            self.assertGreaterEqual(times[i] - times[i - 1], 1.0, "asked again before the 503's Retry-After: 1")

    def test_a_retry_after_past_the_timeout_ends_the_wait_at_the_timeout(self):
        answers = Answers((503, {"error": "no leader yet"}, {"Retry-After": "30"}), wait_answer(True, "completed"))
        ready = (200, {"phase": "ready", "want": "ready", "ready": True})
        client = self.serve({WAIT: answers, "GET /api/system/ready": ready})
        start = time.monotonic()
        with self.assertRaises(TimeoutError):
            client.automation().wait_for_run("run_1", timeout=1.5)
        took = time.monotonic() - start
        self.assertTrue(1.0 <= took < 10, f"gave up after {took:.1f}s, want its 1.5 s timeout")
        self.assertEqual(len(answers.asks), 1, "asked again though the Retry-After outlasts the timeout")

    def test_retry_after_reads_seconds_or_a_date(self):
        now = datetime(2026, 12, 26, 12, 0, 0, tzinfo=timezone.utc)
        for header, want in [
            (None, 0.0), ("", 0.0), ("3", 3.0), (" 120 ", 120.0), ("0", 0.0), ("-5", 0.0), ("soon", 0.0), ("1.5", 0.0),
            (format_datetime(now + timedelta(seconds=7), usegmt=True), 7.0),
            (format_datetime(now - timedelta(minutes=1), usegmt=True), 0.0),
        ]:
            self.assertEqual(_retry_after(header, now), want, f"Retry-After {header!r}")

    def test_a_refused_run_raises_cores_answer(self):
        client = self.serve({WAIT: (403, {"error": "Access denied"})})
        with self.assertRaises(APIError) as cm:
            client.automation().wait_for_run("run_1", timeout=10)
        self.assertEqual(cm.exception.status_code, 403)


if __name__ == "__main__":
    unittest.main()
