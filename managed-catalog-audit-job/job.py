import argparse
import os
import sys
from datetime import datetime, timezone
from uuid import uuid4

from config import load_report_output_uri
from history import compare_findings
from inventory import fetch_current_inventory
from models import Severity
from persistence import (
    AuditRunRecord,
    build_finding_records,
    current_findings_from_records,
)
from redaction import sanitize_uri
from reporting import (
    DURABLE_FILE_NAMES,
    RULE_METADATA,
    AuditReport,
    build_report_files,
    durable_report_location,
    print_report_files,
    print_terminal_report,
)
from rules import run_rules
from spark_persistence import (
    SparkAuditPersistence,
    quiet_iceberg_metrics_logging,
    write_text,
)


def available_rule_keys() -> list[str]:
    return sorted(metadata["key"] for metadata in RULE_METADATA.values())


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Audit managed catalog topology and "
            "configuration across IOMETE environments."
        )
    )

    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help=(
            "Also list unchanged ONGOING findings in the terminal. NEW, "
            "RESOLVED and UNVERIFIED findings are always listed, and the "
            "CSV and Markdown reports always contain every finding."
        ),
    )

    parser.add_argument(
        "--rule",
        action="append",
        choices=available_rule_keys(),
        help=(
            "Show terminal details for only this rule. Can be repeated. "
            "Every rule still runs, is persisted, and appears in the "
            "summary and in the CSV and Markdown reports."
        ),
    )

    return parser.parse_args()


def scan_found_no_environments(
    result,
) -> bool:
    return result.configured_count > 0 and not result.successful_environments


def create_spark_persistence() -> SparkAuditPersistence:
    """
    Create the Spark-backed persistence adapter lazily.

    PySpark is imported here rather than at module import time so commands
    such as `python job.py --help` and local unit tests do not require
    PySpark merely to import job.py.
    """
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

    quiet_iceberg_metrics_logging(spark)

    return SparkAuditPersistence(spark)


def count_findings_by_severity(
    findings,
    severity: Severity,
) -> int:
    return sum(finding.severity == severity for finding in findings)


def write_local_report_files(
    files: dict[str, str],
) -> list[str]:
    paths = []

    for name, content in files.items():
        with open(name, "w", encoding="utf-8") as file:
            file.write(content)

        paths.append(os.path.abspath(name))

    return paths


def write_durable_report_files(
    files: dict[str, str],
    location: str,
    write,
) -> list[str]:
    uris = []

    for name, content in files.items():
        uri = f"{location}/{DURABLE_FILE_NAMES[name]}"
        write(uri, content)
        uris.append(uri)

    return uris


def describe_error(
    error: Exception,
) -> str:
    java_exception = getattr(error, "java_exception", None)
    text = str(java_exception.toString()) if java_exception is not None else str(error)
    first_line = text.strip().splitlines()[0] if text.strip() else type(error).__name__

    return sanitize_uri(first_line)


def main():
    args = parse_args()

    report_output_uri = load_report_output_uri()

    run_id = str(uuid4())

    started_at = datetime.now(timezone.utc)

    result = fetch_current_inventory()

    inventory = result.inventory

    rule_results = run_rules(inventory, result.environment_hosts)

    all_findings = [
        finding for rule_result in rule_results for finding in rule_result.findings
    ]

    persistence = create_spark_persistence()

    persistence.ensure_tables()

    previous_run = persistence.load_previous_complete_run()

    previous_findings = []

    if previous_run is not None:
        previous_records = persistence.load_findings_for_run(previous_run.run_id)

        previous_findings = current_findings_from_records(previous_records)

    finding_deltas = compare_findings(
        current_findings=all_findings,
        previous_findings=previous_findings,
        successful_environments=result.successful_environments,
        unevaluated=[
            scope for rule_result in rule_results for scope in rule_result.unevaluated
        ],
    )

    completed_at = datetime.now(timezone.utc)

    finding_records = build_finding_records(
        run_id=run_id,
        deltas=finding_deltas,
        observed_at=completed_at,
    )

    failed_environments = tuple(failure.environment for failure in result.failures)

    run_record = AuditRunRecord(
        run_id=run_id,
        started_at=started_at,
        completed_at=completed_at,
        scan_status=result.status,
        configured_environment_count=(result.configured_count),
        successful_environment_count=len(result.successful_environments),
        failed_environment_count=len(result.failures),
        catalog_count=inventory.height,
        high_count=count_findings_by_severity(
            all_findings,
            Severity.HIGH,
        ),
        warning_count=count_findings_by_severity(
            all_findings,
            Severity.WARNING,
        ),
        recommendation_count=(
            count_findings_by_severity(
                all_findings,
                Severity.RECOMMENDATION,
            )
        ),
        total_finding_count=len(all_findings),
        failed_environments=(failed_environments),
    )

    # Write findings first and the run summary last.
    #
    # The run row acts as the completion marker. If writing findings fails,
    # no COMPLETE run row is written and a future execution cannot
    # accidentally use an incomplete run as its comparison baseline.
    persistence.save_findings(finding_records)

    persistence.save_run(run_record)

    report = AuditReport(
        run_id=run_id,
        completed_at=completed_at,
        result=result,
        rule_results=tuple(rule_results),
        deltas=tuple(finding_deltas),
        previous_run=previous_run,
    )

    print_terminal_report(
        report,
        verbose=args.verbose,
        selected_rules=args.rule,
    )

    files = build_report_files(report)

    local_paths = write_local_report_files(files)

    durable_paths = None
    durable_error = None

    if report_output_uri is not None:
        try:
            durable_paths = write_durable_report_files(
                files,
                durable_report_location(report_output_uri, completed_at, run_id),
                lambda uri, text: write_text(persistence.spark, uri, text),
            )
        except Exception as error:
            durable_error = describe_error(error)

    print_report_files(
        local_paths,
        report_output_uri,
        durable_paths,
        durable_error,
    )

    if scan_found_no_environments(result):
        print()
        print("=" * 70)
        print(
            f"FATAL: 0 of {result.configured_count} configured "
            "environments were successfully scanned this run. "
            "Diagnostics above and in managed_catalog_audit_runs "
            "reflect this run; exiting non-zero so it is not "
            "reported as a successful audit."
        )
        print("=" * 70)

        sys.exit(1)

    if durable_error is not None:
        print()
        print(
            "ERROR: reports.output-uri is configured but the durable report "
            "copy could not be written. The audit history was saved; exiting "
            "non-zero so the missing report copy is not overlooked."
        )

        sys.exit(1)


if __name__ == "__main__":
    main()
