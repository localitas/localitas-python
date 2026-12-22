"""vault_update_secrets replaces a credential's secret data, keeping its
name and address: PUT .../secrets with the data alone."""

import unittest

from localitas_client import LocalitasClient, NotTextError
from tests.local_core import LocalCore

ROUTE = "PUT /apps/vault/api/credentials/cred-1/secrets"


class TestVaultUpdateSecrets(unittest.TestCase):
    def test_sends_the_data_alone(self):
        core = LocalCore({ROUTE: (204, None)})
        self.addCleanup(core.close)
        LocalitasClient(core.url, "lt_job").vault_update_secrets("cred-1", {"refresh_token": "rotated"})
        call = core.next_call()
        self.assertEqual(f"{call.method} {call.path}", ROUTE)
        self.assertEqual(call.body, {"data": {"refresh_token": "rotated"}})


class TestVaultSecretsAreText(unittest.TestCase):
    def test_secrets_that_are_not_text_are_refused_before_sending(self):
        core = LocalCore({})
        self.addCleanup(core.close)
        client = LocalitasClient(core.url, "lt_job")
        for data in ({"key": b"\xff"}, {"key": "\ud800"}, {"\udc00": "v"}, {"key": "a\udfffb"}):
            with self.subTest(data=data):
                with self.assertRaises(NotTextError):
                    client.vault_create_credential("n", data=data)
                with self.assertRaises(NotTextError):
                    client.vault_update_credential("cred-1", "n", data=data)
                with self.assertRaises(NotTextError):
                    client.vault_update_secrets("cred-1", data)
        with self.assertRaises(NotTextError):
            client.vault_create_credential("n\ud800", data={"k": "v"})
        self.assertTrue(core.calls.empty(), "a refused call reached core")


if __name__ == "__main__":
    unittest.main()
