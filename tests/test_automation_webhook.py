"""AutomationClient's webhook calls against a real local HTTP server standing
in for core's webhook routes, and sign_webhook against the signature core
checks."""
import hashlib
import hmac
import time
import unittest

from localitas_client import LocalitasClient, WEBHOOK_SIGNATURE_HEADER, sign_webhook
from localitas_client.client import APIError
from tests.local_core import LocalCore

ON = {"automation_id": "auto_1", "enabled": True, "url": "https://h/apps/automation/hooks/auto_1",
      "signature_header": "Localitas-Signature"}


class WebhookTest(unittest.TestCase):
    def setUp(self):
        self.core = LocalCore({
            "POST /apps/automation/api/automations/auto_1/webhook": (201, dict(ON, secret="lcwh_one")),
            "POST /apps/automation/api/automations/auto_1/webhook/rotate": (409, {"error": "the webhook is off: enable it first"}),
            "GET /apps/automation/api/automations/auto_1/webhook": (200, ON),
            "DELETE /apps/automation/api/automations/auto_1/webhook": (204, None),
        })
        self.addCleanup(self.core.close)
        self.a = LocalitasClient(base_url=self.core.url, token="t").automation()

    def test_enable_returns_the_secret_and_url(self):
        made = self.a.enable_webhook("auto_1")
        self.assertEqual((made["secret"], made["url"]), ("lcwh_one", "https://h/apps/automation/hooks/auto_1"))
        call = self.core.next_call()
        self.assertEqual((call.method, call.path), ("POST", "/apps/automation/api/automations/auto_1/webhook"))
        self.assertEqual(call.headers.get("authorization"), "Bearer t")

    def test_read_and_disable(self):
        info = self.a.webhook("auto_1")
        self.assertTrue(info["enabled"])
        self.assertNotIn("secret", info)
        self.assertIsNone(self.a.disable_webhook("auto_1"))
        self.core.next_call()
        self.assertEqual(self.core.next_call().method, "DELETE")

    def test_a_refused_rotation_raises_cores_answer(self):
        with self.assertRaises(APIError) as cm:
            self.a.rotate_webhook("auto_1")
        self.assertEqual(cm.exception.status_code, 409)


class SignWebhookTest(unittest.TestCase):
    def test_the_helps_openssl_recipe(self):
        got = sign_webhook("lcwh_test", b'{"city":"Lyon","days":3}', at=1798765432)
        self.assertEqual(got, "t=1798765432,v1=953614cab58cf32236ea28c508535d75100e55eff30186a2cbe3854faf7c4c0c")
        self.assertEqual(WEBHOOK_SIGNATURE_HEADER, "Localitas-Signature")

    def test_now_by_default_and_the_body_signed(self):
        before = int(time.time())
        got = sign_webhook("lcwh_s", b"{}")
        t = int(got.split(",")[0].removeprefix("t="))
        self.assertTrue(before <= t <= int(time.time()))
        want = hmac.new(b"lcwh_s", f"{t}.{{}}".encode(), hashlib.sha256).hexdigest()
        self.assertEqual(got, f"t={t},v1={want}")
        self.assertNotEqual(sign_webhook("lcwh_s", b"{}", at=t), sign_webhook("lcwh_s", b"[]", at=t))
        self.assertNotEqual(sign_webhook("lcwh_s", b"{}", at=t), sign_webhook("lcwh_x", b"{}", at=t))


if __name__ == "__main__":
    unittest.main()
