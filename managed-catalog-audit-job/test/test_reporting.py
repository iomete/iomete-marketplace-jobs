import contextlib
import io
import re
import unittest
from datetime import datetime, timezone

import polars as pl

from history import compare_findings
from models import InventoryResult, ScanFailure
from persistence import AuditRunRecord
from reporting import (
    DEFAULT_FINDINGS_FILE,
    DEFAULT_INVENTORY_FILE,
    DEFAULT_MARKDOWN_FILE,
    AuditReport,
    build_report_files,
    build_terminal_report,
    durable_report_location,
    print_report_files,
)
from rules import run_rules

COMPLETED_AT = datetime(2026, 10, 7, 14, 2, 31, tzinfo=timezone.utc)

ACCESS_KEY_A = "AKIAEXAMPLEKEYAAAA1"
ACCESS_KEY_B = "AKIAEXAMPLEKEYBBBB2"
SECRET_KEY = "wJalrSecretExampleValue123"
PROPERTY_TOKEN = "tok-property-value-987"
URI_PASSWORD = "uriPa55word"
SECRETS = (ACCESS_KEY_A, ACCESS_KEY_B, SECRET_KEY, PROPERTY_TOKEN, URI_PASSWORD)


def catalog_row(env, name, **overrides):
    row = {
        "env_name": env,
        "name": name,
        "catalogType_classification": "internal",
        "catalogType_type": "iceberg",
        "catalogType_subtype": "rest",
        "properties_uri": f"http://svc/internal/catalogs/{name}",
        "lakehouseDir": f"s3a://lake/{name}",
        "credentials_endpoint": "https://objects.example",
        "credentials_accessKey": ACCESS_KEY_A,
        "credentials_secretKey": "********",
        "properties_rest.auth.token": "********",
    }
    row.update(overrides)
    return row


def fleet_rows():
    return [
        catalog_row("a1", "sales"),
        catalog_row("a2", "sales", lakehouseDir="s3a://other/sales"),
        catalog_row("a1", "finance"),
        catalog_row("a3", "finance", credentials_accessKey=ACCESS_KEY_B),
        catalog_row(
            "a2",
            "finance_ext",
            catalogType_classification="external",
            properties_uri="https://cp-a9.example/catalogs/missing",
            lakehouseDir="s3a://lake/missing",
        ),
    ]


def result_for(rows, successful=("a1", "a2", "a3"), failures=()):
    return InventoryResult(
        inventory=pl.DataFrame(rows),
        configured_count=len(successful) + len(failures),
        successful_environments=tuple(successful),
        failures=tuple(failures),
        environment_hosts={"cp-a1.example": "a1"},
    )


def build_report(result, previous_findings=(), previous_run=None):
    rule_results = run_rules(result.inventory, result.environment_hosts)
    findings = [finding for rule in rule_results for finding in rule.findings]
    deltas = compare_findings(
        current_findings=findings,
        previous_findings=list(previous_findings),
        successful_environments=result.successful_environments,
        unevaluated=[scope for rule in rule_results for scope in rule.unevaluated],
    )

    return AuditReport(
        run_id="run-2",
        completed_at=COMPLETED_AT,
        result=result,
        rule_results=tuple(rule_results),
        deltas=tuple(deltas),
        previous_run=previous_run,
    )


def previous_run_record():
    return AuditRunRecord(
        run_id="run-1",
        started_at=COMPLETED_AT,
        completed_at=COMPLETED_AT,
        scan_status="COMPLETE",
        configured_environment_count=3,
        successful_environment_count=3,
        failed_environment_count=0,
        catalog_count=5,
        high_count=2,
        warning_count=0,
        recommendation_count=1,
        total_finding_count=3,
        failed_environments=(),
    )


def terminal(report, **kwargs):
    return "\n".join(build_terminal_report(report, **kwargs))


def first_run():
    return build_report(result_for(fleet_rows()))


def second_identical_run():
    first = first_run()

    return build_report(
        result_for(fleet_rows()),
        previous_findings=first.current_findings,
        previous_run=previous_run_record(),
    )


class TestTerminalSummary(unittest.TestCase):
    def test_every_rule_is_listed_including_zero(self):
        text = terminal(first_run())

        self.assertRegex(
            text, r"MC001  Catalog managed by more than one environment\s+2\n"
        )
        self.assertRegex(
            text, r"MC002  Internal catalog URI does not match the catalog\s+0\n"
        )
        self.assertRegex(
            text, r"MC003  Same storage location reached with different keys\s+1\n"
        )
        self.assertRegex(text, r"MC004  External catalog target cannot be resolved\s+1")

    def test_rules_without_inventory_are_marked_not_evaluated(self):
        result = InventoryResult(
            inventory=pl.DataFrame(),
            configured_count=1,
            successful_environments=("a1",),
        )

        text = terminal(build_report(result))

        self.assertEqual(text.count("not evaluated"), 8)
        self.assertIn("No catalogs were collected", text)

    def test_first_run_explains_everything_is_new(self):
        text = terminal(first_run())

        self.assertIn(
            "No previous complete run, so every current finding is NEW.", text
        )
        self.assertRegex(text, r"NEW\s+4\n")

    def test_unchanged_second_run(self):
        text = terminal(second_identical_run())

        self.assertRegex(text, r"NEW\s+0\n")
        self.assertRegex(text, r"RESOLVED\s+0\n")
        self.assertRegex(text, r"UNVERIFIED\s+0\n")
        self.assertIn("4 ongoing findings are unchanged.", text)
        self.assertRegex(
            text, r"Previous complete run\s+run-1 \(2026-10-07 14:02:31 UTC\)"
        )

    def test_failed_environment_is_listed(self):
        result = result_for(
            fleet_rows(),
            successful=("a1", "a2"),
            failures=(ScanFailure("a3", "URLError", "timed out"),),
        )

        text = terminal(build_report(result))

        self.assertIn("PARTIAL", text)
        self.assertIn("a3: URLError - timed out", text)


class TestTerminalDetails(unittest.TestCase):
    def test_rule_explanation_appears_once(self):
        text = terminal(first_run())

        self.assertEqual(text.count("Checks    Whether the same catalog name"), 1)
        self.assertIn("Checked   2 internal catalog names", text)

    def test_new_findings_show_evidence(self):
        text = terminal(first_run())

        self.assertIn("  - sales", text)
        self.assertIn("      a1: s3a://lake/sales", text)
        self.assertIn("      a2: s3a://other/sales", text)
        self.assertIn("different storage locations", text)
        self.assertIn("Key A: a1", text)
        self.assertIn("Key B: a3", text)
        self.assertIn("Target host: cp-a9.example (not the host of any", text)

    def test_ongoing_is_summarised_unless_verbose(self):
        report = second_identical_run()

        default = terminal(report)
        verbose = terminal(report, verbose=True)

        self.assertIn(
            "1 unchanged finding. Run with -v/--verbose to list them.", default
        )
        self.assertNotIn("      a1: s3a://lake/sales", default)
        self.assertIn("      a1: s3a://lake/sales", verbose)

    def test_resolved_finding_is_listed(self):
        first = first_run()
        rows = [row for row in fleet_rows() if row["name"] != "finance_ext"]

        text = terminal(
            build_report(
                result_for(rows),
                previous_findings=first.current_findings,
                previous_run=previous_run_record(),
            )
        )

        self.assertIn("RESOLVED (1)", text)
        self.assertIn("No longer detected", text)

    def test_unverified_finding_explains_why(self):
        first = first_run()
        result = result_for(
            [row for row in fleet_rows() if row["env_name"] != "a3"],
            successful=("a1", "a2"),
            failures=(ScanFailure("a3", "URLError", "timed out"),),
        )

        text = terminal(
            build_report(
                result,
                previous_findings=first.current_findings,
                previous_run=previous_run_record(),
            )
        )

        self.assertIn("UNVERIFIED (1)", text)
        self.assertIn("a3 failed in this run", text)

    def test_rule_option_limits_details_not_summary(self):
        text = terminal(first_run(), selected_rules=["external-target-resolution"])

        self.assertIn("MC002  Internal catalog URI does not match the catalog", text)
        self.assertIn("limited to external-target-resolution (--rule)", text)
        self.assertNotIn("Checks    Whether the same catalog name", text)
        self.assertIn("Checks    Whether each external Iceberg REST", text)

    def test_long_lists_are_truncated(self):
        rows = [
            catalog_row("a1", f"c{index:03d}", properties_uri="http://svc/wrong")
            for index in range(105)
        ]

        text = terminal(build_report(result_for(rows, successful=("a1",))))

        self.assertIn("NEW (105)", text)
        self.assertIn("- ... truncated 5 additional finding(s)", text)


def flat(text):
    return " ".join(text.split())


def masked_finance_rows():
    return [
        catalog_row("a3", "finance", credentials_accessKey="********")
        if row["env_name"] == "a3" and row["name"] == "finance"
        else row
        for row in fleet_rows()
    ]


class TestMC003Evaluability(unittest.TestCase):
    def test_partially_evaluated_rule_is_labelled(self):
        rows = fleet_rows() + [
            catalog_row("a2", "finance", credentials_accessKey="********")
        ]

        text = terminal(build_report(result_for(rows)))

        self.assertRegex(
            text,
            r"MC003  Same storage location reached with different keys\s+"
            r"1 \(partial\)\n",
        )
        self.assertIn("partially evaluated; 1 finding", flat(text))
        self.assertIn("Not compared (masked by the catalog API): a2.", flat(text))
        self.assertIn("Not compared: a2 (masked by the catalog API)", text)

    def test_rule_without_comparable_credentials_is_not_evaluated(self):
        text = terminal(build_report(result_for(masked_finance_rows())))

        self.assertRegex(
            text,
            r"MC003  Same storage location reached with different keys\s+"
            r"not evaluated\n",
        )
        self.assertIn("insufficient credential identity", flat(text))

    def test_masked_environment_leaves_finding_unverified_with_reason(self):
        report = build_report(
            result_for(masked_finance_rows()),
            previous_findings=first_run().current_findings,
            previous_run=previous_run_record(),
        )
        reason = "a3 could not be compared (masked by the catalog API)"

        self.assertIn("UNVERIFIED (1)", terminal(report))
        self.assertIn(reason, flat(terminal(report)))
        self.assertIn(reason, build_report_files(report)[DEFAULT_MARKDOWN_FILE])


class TestReportFiles(unittest.TestCase):
    def test_findings_csv_has_lifecycle_for_every_status(self):
        first = first_run()
        rows = [row for row in fleet_rows() if row["name"] != "finance_ext"]
        report = build_report(
            result_for(rows),
            previous_findings=first.current_findings,
            previous_run=previous_run_record(),
        )

        findings = pl.read_csv(
            io.StringIO(build_report_files(report)[DEFAULT_FINDINGS_FILE])
        )

        self.assertIn("lifecycle_status", findings.columns)
        self.assertIn("finding_fingerprint", findings.columns)
        self.assertEqual(
            sorted(findings["lifecycle_status"].to_list()),
            ["ONGOING", "ONGOING", "ONGOING", "RESOLVED"],
        )

    def test_inventory_csv_replaces_credentials_with_state(self):
        inventory = pl.read_csv(
            io.StringIO(build_report_files(first_run())[DEFAULT_INVENTORY_FILE])
        )

        self.assertNotIn("credentials_accessKey", inventory.columns)
        self.assertNotIn("credentials_secretKey", inventory.columns)
        self.assertEqual(
            set(inventory["credentials_accessKey_state"].to_list()), {"set"}
        )
        self.assertEqual(
            set(inventory["credentials_secretKey_state"].to_list()), {"masked"}
        )

    def test_markdown_lists_every_rule(self):
        markdown = build_report_files(second_identical_run())[DEFAULT_MARKDOWN_FILE]

        for rule_id in ("MC001", "MC002", "MC003", "MC004"):
            self.assertIn(f"## {rule_id} - ", markdown)

        self.assertIn("### ONGOING (1)", markdown)

    def test_credential_values_never_leave_the_inventory(self):
        rows = fleet_rows() + [
            catalog_row(
                "a2",
                "leaky",
                credentials_secretKey=SECRET_KEY,
                **{"properties_rest.auth.token": PROPERTY_TOKEN},
                properties_uri=(
                    f"https://admin:{URI_PASSWORD}@svc/internal/catalogs/other"
                    f"?token={PROPERTY_TOKEN}"
                ),
            )
        ]
        report = build_report(result_for(rows))
        printed = io.StringIO()

        with contextlib.redirect_stdout(printed):
            print("\n".join(build_terminal_report(report, verbose=True)))
            print_report_files(
                ["/app/x"], f"s3a://u:{URI_PASSWORD}@bucket/p", None, "boom"
            )

        outputs = [printed.getvalue(), *build_report_files(report).values()]

        for output in outputs:
            for secret in SECRETS:
                self.assertNotIn(secret, output)


class TestReportLocations(unittest.TestCase):
    def test_durable_location_layout(self):
        self.assertEqual(
            durable_report_location("s3a://bucket/audit/", COMPLETED_AT, "run-2"),
            "s3a://bucket/audit/2026-10-07/run-2",
        )

    def test_report_files_section_labels_local_copies_ephemeral(self):
        printed = io.StringIO()

        with contextlib.redirect_stdout(printed):
            print_report_files(["/app/managed_catalog_findings.csv"], None)

        text = printed.getvalue()

        self.assertIn("Local copies, ephemeral (removed with the driver pod)", text)
        self.assertIn("not configured (set reports.output-uri", text)
        self.assertIn("spark_catalog.iomete_system_db.managed_catalog_audit_runs", text)

    def test_durable_paths_are_listed(self):
        printed = io.StringIO()

        with contextlib.redirect_stdout(printed):
            print_report_files(
                ["/app/a.csv"],
                "s3a://bucket/audit",
                ["s3a://bucket/audit/2026-10-07/run-2/findings.csv"],
            )

        self.assertIn(
            "- s3a://bucket/audit/2026-10-07/run-2/findings.csv", printed.getvalue()
        )


if __name__ == "__main__":
    unittest.main()
