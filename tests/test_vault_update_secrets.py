"""vault_update_secrets replaces a credential's secret data, keeping its
name and address: PUT .../secrets with the data alone."""

import unittest

from localitas_client import LocalitasClient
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


if __name__ == "__main__":
    unittest.main()
