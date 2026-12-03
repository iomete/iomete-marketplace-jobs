import os
import tempfile
import unittest

import polars as pl

from job import (
    describe_error,
    scan_found_no_environments,
    write_durable_report_files,
    write_local_report_files,
)
from models import InventoryResult
from reporting import (
    DEFAULT_FINDINGS_FILE,
    DEFAULT_INVENTORY_FILE,
    DEFAULT_MARKDOWN_FILE,
)

FILES = {
    DEFAULT_FINDINGS_FILE: "findings",
    DEFAULT_INVENTORY_FILE: "inventory",
    DEFAULT_MARKDOWN_FILE: "report",
}


def result_with(
    configured_count,
    successful_environments,
):
    return InventoryResult(
        inventory=pl.DataFrame(),
        configured_count=configured_count,
        successful_environments=successful_environments,
    )


class TestScanFoundNoEnvironments(unittest.TestCase):
    def test_false_when_at_least_one_environment_succeeded(self):
        self.assertFalse(scan_found_no_environments(result_with(2, ("a2",))))

    def test_true_when_configured_but_none_succeeded(self):
        self.assertTrue(scan_found_no_environments(result_with(2, ())))

    def test_false_when_nothing_is_configured(self):
        self.assertFalse(scan_found_no_environments(result_with(0, ())))


class TestReportFileWriting(unittest.TestCase):
    def test_local_files_are_written_to_the_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            previous = os.getcwd()
            os.chdir(directory)
            self.addCleanup(os.chdir, previous)

            paths = write_local_report_files(FILES)

            self.assertEqual(
                [os.path.basename(path) for path in paths],
                list(FILES),
            )

            with open(DEFAULT_MARKDOWN_FILE, encoding="utf-8") as file:
                self.assertEqual(file.read(), "report")

    def test_durable_files_use_short_names_under_the_run_location(self):
        written = {}

        uris = write_durable_report_files(
            FILES,
            "s3a://bucket/audit/2026-10-07/run-1",
            written.__setitem__,
        )

        self.assertEqual(
            uris,
            [
                "s3a://bucket/audit/2026-10-07/run-1/findings.csv",
                "s3a://bucket/audit/2026-10-07/run-1/inventory.csv",
                "s3a://bucket/audit/2026-10-07/run-1/report.md",
            ],
        )
        self.assertEqual(
            written["s3a://bucket/audit/2026-10-07/run-1/report.md"], "report"
        )


class TestDescribeError(unittest.TestCase):
    def test_java_exception_text_is_used_and_sanitized(self):
        class JavaException:
            def toString(self):
                return (
                    "java.nio.file.AccessDeniedException: "
                    "s3a://user:secret@bucket/audit?x=1\n\tat stack"
                )

        error = Exception("An error occurred while calling o1.create")
        error.java_exception = JavaException()

        self.assertEqual(
            describe_error(error),
            "java.nio.file.AccessDeniedException: s3a://bucket/audit",
        )

    def test_plain_exception_message(self):
        self.assertEqual(describe_error(ValueError("bad uri")), "bad uri")


if __name__ == "__main__":
    unittest.main()
