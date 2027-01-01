import tempfile
import unittest

from verify_all import SECRET_RE, run_checks


class TestVerifyAll(unittest.TestCase):
    def test_missing_evidence_files_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            res = run_checks(tmp)
            self.assertGreater(res["failed"], 0)
            self.assertTrue(any(f["name"].endswith(":exists") for f in res["failures"]))

    def test_secret_regex_catches_tokens_and_keys(self):
        samples = [
            "bxd_1234567890abcdef",
            "rgc_65fca5720f46e9ddcbf5",
            "VIRTAX_API_KEY=abc",
            "VIRTAX_TOKEN=xyz",
            "Authorization: Bearer abcdefghijklmnopqrstuvwxyz",
            "-----BEGIN RSA PRIVATE KEY-----",
        ]
        for s in samples:
            self.assertIsNotNone(SECRET_RE.search(s), f"SECRET_RE missed: {s}")


if __name__ == "__main__":
    unittest.main()
