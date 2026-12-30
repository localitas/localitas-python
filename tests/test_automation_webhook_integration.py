"""Integration test for an automation's webhook: enabled through node 1, a
request signed with sign_webhook (or sign_webhook_github) and no token runs
the automation through node 2; a rotated-out secret is taken until a
rotation with expire_previous; unsigned, expired and disabled ones are
refused. Requires the integration cluster (make integration-cluster-start).
"""
import json
import os
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from localitas_client import (
    GITHUB_SIGNATURE_HEADER, WEBHOOK_SIGNATURE_HEADER, sign_webhook, sign_webhook_github, webhook_payload,
)
from tests.test_automation_controls_integration import HeldEndpoint, node


def post_hook(base, automation_id, body, secret=None, github=False, headers=None):
    """POST body to the webhook through base, no token, signed with secret,
    GitHub's way when github, with headers added."""
    req = Request(f"{base}/apps/automation/hooks/{automation_id}", data=body, method="POST",
                  headers={"Content-Type": "application/json", **(headers or {})})
    if secret and github:
        req.add_header(GITHUB_SIGNATURE_HEADER, sign_webhook_github(secret, body))
    elif secret:
        req.add_header(WEBHOOK_SIGNATURE_HEADER, sign_webhook(secret, body))
    try:
        with urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


class TestAutomationWebhook(unittest.TestCase):
    def test_a_signed_post_with_no_token_runs_it(self):
        n1 = node(1)
        n2url = os.environ["INTEG_NODE2_URL"]
        ep = HeldEndpoint()
        ep.release.set()
        self.addCleanup(ep.close)
        name = f"sdk_py_webhook_{int(time.time() * 1000000)}"
        auto = n1._do("POST", "/apps/automation/api/automations", {
            "name": name, "description": "python sdk webhook test", "trigger_type": "manual", "is_enabled": True,
            "dag_config": {"dag_id": name, "name": name, "description": "", "nodes": [
                {"node_id": "work", "node_type": "http-api", "execution_strategy": "any_node",
                 "metadata": {"url": ep.url + "/work", "method": "POST", "max_retries": 0, "timeout_ms": 30000}},
            ]},
        })
        self.addCleanup(n1._do, "DELETE", f"/apps/automation/api/automations/{auto['id']}")
        a = n1.automation()

        made = a.enable_webhook(auto["id"])
        self.assertTrue(made["secret"])
        self.assertNotIn("secret", a.webhook(auto["id"]))
        self.assertEqual(post_hook(n2url, auto["id"], b"{}")[0], 401)
        code, answer = post_hook(n2url, auto["id"], b"{}", made["secret"])
        self.assertEqual(code, 202, answer)
        run = a.wait_for_run(answer["run_id"], timeout=120)
        self.assertEqual((run["status"], run["triggered_by"]), ("completed", "webhook"))
        self.assertEqual(webhook_payload(run), {"body": {}, "headers": {"content_type": "application/json"}})

        push = b'{"ref":"refs/heads/main","repository":{"full_name":"octo/hello"},"commits":[],"pusher":{"name":"octo"}}'
        code, answer = post_hook(n2url, auto["id"], push, made["secret"], github=True,
                                 headers={"X-GitHub-Event": "push", "X-GitHub-Delivery": "sdk-py-delivery"})
        self.assertEqual(code, 202, answer)
        pushed = webhook_payload(a.wait_for_run(answer["run_id"], timeout=120))
        self.assertEqual(pushed["body"], json.loads(push))
        self.assertEqual((pushed["headers"]["x_github_event"], pushed["headers"]["x_github_delivery"]), ("push", "sdk-py-delivery"))
        self.assertNotIn("x_hub_signature_256", pushed["headers"])
        self.assertNotIn(made["secret"], json.dumps(pushed))
        self.assertEqual(post_hook(n2url, auto["id"], b"{}", made["secret"] + "x", github=True)[0], 401)

        rotated = a.rotate_webhook(auto["id"])
        self.assertNotEqual(rotated["secret"], made["secret"])
        self.assertTrue(rotated.get("previous_secret_expires_at"))
        self.assertEqual(a.webhook(auto["id"]).get("previous_secret_expires_at"), rotated["previous_secret_expires_at"])
        self.assertIn(post_hook(n2url, auto["id"], b"{}", made["secret"])[0], (200, 202))
        self.assertIn(post_hook(n2url, auto["id"], b"{}", rotated["secret"])[0], (200, 202))
        expired = a.rotate_webhook(auto["id"], expire_previous=True)
        self.assertNotIn("previous_secret_expires_at", expired)
        for old in (made["secret"], rotated["secret"]):
            self.assertEqual(post_hook(n2url, auto["id"], b"{}", old)[0], 401)
        self.assertEqual(post_hook(n2url, auto["id"], b"{}", expired["secret"])[0], 202)
        a.disable_webhook(auto["id"])
        self.assertEqual(post_hook(n2url, auto["id"], b"{}", expired["secret"])[0], 401)


if __name__ == "__main__":
    unittest.main()
