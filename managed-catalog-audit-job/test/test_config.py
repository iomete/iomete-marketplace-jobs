import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout

from config import load_environments, load_report_output_uri


def write_config(contents: str) -> str:
    handle = tempfile.NamedTemporaryFile(
        mode="w",
        suffix=".conf",
        delete=False,
    )

    handle.write(contents)
    handle.close()

    return handle.name


class TestLoadEnvironments(unittest.TestCase):
    def setUp(self):
        self.addCleanup(
            os.environ.pop,
            "TEST_MC_AUDIT_TOKEN",
            None,
        )

    def test_resolves_token_from_environment_variable(self):
        os.environ["TEST_MC_AUDIT_TOKEN"] = "secret-token-value"

        path = write_config(
            """
            environments: [
              { name: "a2", uri: "https://a2", token-env-var: "TEST_MC_AUDIT_TOKEN" }
            ]
            """
        )
        self.addCleanup(os.remove, path)

        environments = load_environments(path)

        self.assertEqual(len(environments), 1)
        self.assertEqual(environments[0].name, "a2")
        self.assertEqual(environments[0].uri, "https://a2")
        self.assertEqual(environments[0].token, "secret-token-value")

    def test_missing_token_env_var_raises(self):
        path = write_config(
            """
            environments: [
              { name: "a2", uri: "https://a2", token-env-var: "TEST_MC_AUDIT_TOKEN_UNSET" }
            ]
            """
        )
        self.addCleanup(os.remove, path)

        with self.assertRaises(ValueError) as context:
            load_environments(path)

        self.assertIn("a2", str(context.exception))
        self.assertIn("TEST_MC_AUDIT_TOKEN_UNSET", str(context.exception))

    def test_empty_environments_list_raises(self):
        path = write_config(
            """
            environments: []
            """
        )
        self.addCleanup(os.remove, path)

        with self.assertRaises(ValueError) as context:
            load_environments(path)

        self.assertIn("No environments configured", str(context.exception))

    def test_missing_environments_key_raises(self):
        path = write_config("")
        self.addCleanup(os.remove, path)

        with self.assertRaises(ValueError) as context:
            load_environments(path)

        self.assertIn("No environments configured", str(context.exception))

    def test_token_value_is_never_printed(self):
        os.environ["TEST_MC_AUDIT_TOKEN"] = "secret-token-value"

        path = write_config(
            """
            environments: [
              { name: "a2", uri: "https://a2", token-env-var: "TEST_MC_AUDIT_TOKEN" }
            ]
            """
        )
        self.addCleanup(os.remove, path)

        captured = io.StringIO()

        with redirect_stdout(captured):
            load_environments(path)

        self.assertNotIn(
            "secret-token-value",
            captured.getvalue(),
        )


class TestReportOutputUri(unittest.TestCase):
    def _load(self, contents):
        path = write_config(contents)
        self.addCleanup(os.remove, path)

        return load_report_output_uri(path)

    def test_absent_means_not_configured(self):
        self.assertIsNone(self._load("environments: []"))

    def test_blank_means_not_configured(self):
        self.assertIsNone(self._load('reports { output-uri = "  " }'))

    def test_value_is_returned(self):
        self.assertEqual(
            self._load('reports { output-uri = "s3a://bucket/audit" }'),
            "s3a://bucket/audit",
        )

    def test_value_without_scheme_is_rejected(self):
        with self.assertRaises(ValueError):
            self._load('reports { output-uri = "bucket/audit" }')


if __name__ == "__main__":
    unittest.main()
