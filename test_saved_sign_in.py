import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import bridge_saved_sign_in as saved
import bridge_session as bs

VALUES = {"user_id": "owner", "refresh_token": "SECRET-REFRESH", "client_id": "C", "region": "us-west-2",
          "v3_endpoint": "https://api.example.com/v3/v3-query", "bridge_secret": "PAIR-SECRET",
          "principal": "sub:a", "account_label": "a@example.com"}


class SavedSignIn(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.file = Path(folder.name) / "sign-in.bin"
        for p in (patch.object(saved, "path", lambda: self.file), patch.object(saved, "_last_saved", None)):
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(bs.install, None)
        self.logged = []

    def test_it_is_encrypted_and_comes_back_after_a_restart(self):
        self.assertTrue(saved.save(VALUES, self.logged.append))
        raw = self.file.read_bytes()
        for secret in () if not saved.encrypted() else (b"SECRET-REFRESH", b"PAIR-SECRET", b"owner"):
            self.assertNotIn(secret, raw)
        self.assertNotIn("SECRET", " ".join(self.logged))
        state = {}
        session = saved.restore(state, query_endpoint="https://api.example.com/query", services=["local_fs"], log=self.logged.append)
        self.assertIs(bs.current(), session)
        self.assertEqual((session.user_id, session._refresh_token, session.services), ("owner", "SECRET-REFRESH", ["local_fs"]))
        self.assertEqual((state["bridge_secret"], state["bridge_secret_expires_at"], state["paired_principal"]), ("PAIR-SECRET", 0, "sub:a"))

    def test_without_windows_encryption_only_this_account_can_read_it(self):
        import os, stat
        with patch.object(saved, "encrypted", lambda: False):
            self.assertTrue(saved.save(VALUES, self.logged.append))
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(self.file.stat().st_mode), 0o600)
            self.assertEqual(saved.load(self.logged.append)["refresh_token"], "SECRET-REFRESH")
            saved.save({**VALUES, "refresh_token": "NEWER"}, self.logged.append)
            self.assertEqual(saved.load(self.logged.append)["refresh_token"], "NEWER")

    def test_a_damaged_file_or_another_address_is_not_used(self):
        self.file.write_bytes(b"not encrypted")
        self.assertIsNone(saved.restore({}, query_endpoint="https://api.example.com/query", services=[], log=self.logged.append))
        saved.save(VALUES, self.logged.append)
        self.assertIsNone(saved.restore({}, query_endpoint="https://elsewhere.example.com/query", services=[], log=self.logged.append))

    def test_it_is_deleted_when_the_sign_in_is_refused_but_kept_through_an_outage(self):
        class Reply:
            def __init__(self, status, text):
                self.status_code, self.text = status, text
        session = saved.save(VALUES, self.logged.append) and saved.restore({}, query_endpoint="https://api.example.com/q", services=[], log=self.logged.append)
        session._post = lambda *a, **k: Reply(500, "unavailable")
        with self.assertRaises(RuntimeError):
            session.current_id_token()
        self.assertTrue(self.file.exists())
        session._post = lambda *a, **k: Reply(400, '{"__type":"NotAuthorizedException"}')
        with self.assertRaises(RuntimeError):
            session.current_id_token()
        self.assertFalse(self.file.exists())


if __name__ == "__main__":
    unittest.main()
