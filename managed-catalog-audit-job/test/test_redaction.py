import unittest

from redaction import credential_state, is_masked, is_sensitive_column, sanitize_uri


class TestSanitizeUri(unittest.TestCase):
    def test_userinfo_is_removed(self):
        self.assertEqual(
            sanitize_uri("https://user:pa55word@cp.example.com/catalogs/finance"),
            "https://cp.example.com/catalogs/finance",
        )

    def test_query_and_fragment_are_removed(self):
        self.assertEqual(
            sanitize_uri("https://cp.example.com/catalogs/finance?token=abc#frag"),
            "https://cp.example.com/catalogs/finance",
        )

    def test_uri_inside_text_is_sanitized(self):
        self.assertEqual(
            sanitize_uri("storage 's3a://key:secret@bucket/path?x=1' differs"),
            "storage 's3a://bucket/path' differs",
        )

    def test_plain_values_are_unchanged(self):
        self.assertEqual(sanitize_uri("s3a://bucket/finance"), "s3a://bucket/finance")
        self.assertEqual(sanitize_uri("finance"), "finance")
        self.assertIsNone(sanitize_uri(None))


class TestCredentialState(unittest.TestCase):
    def test_states(self):
        self.assertIsNone(credential_state(None))
        self.assertEqual(credential_state(""), "empty")
        self.assertEqual(credential_state("********"), "masked")
        self.assertEqual(credential_state("AKIAEXAMPLE"), "set")

    def test_is_masked(self):
        self.assertTrue(is_masked("********"))
        self.assertFalse(is_masked(""))
        self.assertFalse(is_masked("AB**"))

    def test_sensitive_columns(self):
        self.assertTrue(is_sensitive_column("credentials_accessKey"))
        self.assertTrue(is_sensitive_column("credentials_secretKey"))
        self.assertTrue(is_sensitive_column("properties_rest.auth.token"))
        self.assertTrue(is_sensitive_column("properties_jdbc.password"))
        self.assertFalse(is_sensitive_column("credentials_endpoint"))
        self.assertFalse(is_sensitive_column("properties_uri"))
        self.assertFalse(is_sensitive_column("lakehouseDir"))


if __name__ == "__main__":
    unittest.main()
