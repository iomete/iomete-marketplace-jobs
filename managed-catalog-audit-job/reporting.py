import textwrap
from dataclasses import dataclass
from datetime import datetime, timezone

import polars as pl

from history import FindingDelta, FindingStatus, finding_scope, unevaluated_for
from models import (
    Finding,
    InventoryResult,
    RuleResult,
    ScanFailure,
    Severity,
    UnevaluatedScope,
)
from persistence import FINDINGS_TABLE, RUNS_TABLE, AuditRunRecord
from redaction import credential_state, is_sensitive_column, sanitize_uri

DEFAULT_FINDINGS_FILE = "managed_catalog_findings.csv"
DEFAULT_INVENTORY_FILE = "managed_catalog_inventory.csv"
DEFAULT_MARKDOWN_FILE = "managed_catalog_audit.md"

DURABLE_FILE_NAMES = {
    DEFAULT_FINDINGS_FILE: "findings.csv",
    DEFAULT_INVENTORY_FILE: "inventory.csv",
    DEFAULT_MARKDOWN_FILE: "report.md",
}

WIDTH = 76
SEPARATOR = "=" * WIDTH
RULE_SEPARATOR = "-" * WIDTH
MAX_LISTED_FINDINGS = 100

STATUS_ORDER = (
    FindingStatus.NEW,
    FindingStatus.RESOLVED,
    FindingStatus.UNVERIFIED,
    FindingStatus.ONGOING,
)

RULE_METADATA = {
    "MC001": {
        "key": "catalog-ownership",
        "name": "Catalog managed by more than one environment",
        "severity": Severity.HIGH,
        "checks": (
            "Whether the same catalog name is configured as internal "
            "(managed) in more than one environment."
        ),
        "matters": (
            "An internal catalog is owned by the environment that manages "
            "it. Two owners make it unclear which environment controls the "
            "catalog's metadata and changes."
        ),
        "action": (
            "Keep the catalog internal in one environment and configure the "
            "other environments to use it as an external catalog."
        ),
        "checked": ("internal catalog name", "internal catalog names"),
    },
    "MC002": {
        "key": "internal-uri-consistency",
        "name": "Internal catalog URI does not match the catalog",
        "severity": Severity.HIGH,
        "checks": (
            "Whether each internal Iceberg REST catalog has a properties_uri "
            "that ends in /internal/catalogs/<its own name>."
        ),
        "matters": (
            "A missing, malformed or mismatched URI can send clients to the "
            "wrong catalog or stop the catalog from resolving."
        ),
        "action": (
            "Correct properties_uri so it points to "
            "/internal/catalogs/<catalog-name> for this catalog."
        ),
        "checked": ("internal Iceberg REST catalog", "internal Iceberg REST catalogs"),
    },
    "MC003": {
        "key": "storage-credential-variation",
        "name": "Same storage location reached with different keys",
        "severity": Severity.RECOMMENDATION,
        "checks": (
            "Whether environments that use the same catalog and storage "
            "location authenticate with different object-storage access "
            "keys. Key values are never shown; environments are grouped by "
            "the key they share."
        ),
        "matters": (
            "This is supported, but several keys for one location make key "
            "rotation and access review harder."
        ),
        "action": (
            "No immediate action is required. Where practical, use one "
            "access key per storage location."
        ),
        "checked": (
            "storage location shared by two or more environments",
            "storage locations shared by two or more environments",
        ),
    },
    "MC004": {
        "key": "external-target-resolution",
        "name": "External catalog target cannot be resolved",
        "severity": Severity.HIGH,
        "checks": (
            "Whether each external Iceberg REST catalog's properties_uri "
            "names a target catalog that exists as an internal catalog, with "
            "the same lakehouseDir, in a scanned environment."
        ),
        "matters": (
            "An external catalog that resolves to nothing is stale, "
            "mistyped, or reads storage that no audited environment manages."
        ),
        "action": (
            "Confirm the target catalog exists and that both catalogs use the "
            "same lakehouseDir. A target that lives in an environment outside "
            "this audit is also reported here."
        ),
        "checked": ("external Iceberg REST catalog", "external Iceberg REST catalogs"),
    },
}


@dataclass(frozen=True)
class AuditReport:
    run_id: str
    completed_at: datetime
    result: InventoryResult
    rule_results: tuple[RuleResult, ...]
    deltas: tuple[FindingDelta, ...]
    previous_run: AuditRunRecord | None = None

    @property
    def current_findings(self) -> list[Finding]:
        return [
            delta.finding
            for delta in self.deltas
            if delta.status in (FindingStatus.NEW, FindingStatus.ONGOING)
        ]

    @property
    def unevaluated(self) -> list[UnevaluatedScope]:
        return [
            scope
            for rule_result in self.rule_results
            for scope in rule_result.unevaluated
        ]


def get_rule_key(
    rule_id: str,
) -> str:
    metadata = RULE_METADATA.get(rule_id)

    if metadata is None:
        return rule_id.lower()

    return metadata["key"]


def _rule_name(
    rule_id: str,
) -> str:
    return RULE_METADATA.get(rule_id, {}).get("name", "Unknown rule")


def _describe_failure(failure: ScanFailure) -> str:
    if failure.is_auth_failure:
        return (
            "Authentication failure - verify or rotate the credential "
            f"referenced by '{failure.credential_reference}'"
        )

    return f"{failure.error_type} - {sanitize_uri(failure.message)}"


def _plural(
    count: int,
    singular: str,
    plural: str | None = None,
) -> str:
    return f"{count} {singular if count == 1 else (plural or singular + 's')}"


def _format_time(
    value: datetime | None,
) -> str:
    if value is None:
        return "unknown"

    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    return value.strftime("%Y-%m-%d %H:%M:%S")


def _status_counts(
    deltas,
) -> dict[FindingStatus, int]:
    return {
        status: sum(1 for delta in deltas if delta.status == status)
        for status in FindingStatus
    }


def _deltas_for_rule(
    report: AuditReport,
    rule_id: str,
) -> list[FindingDelta]:
    return sorted(
        (delta for delta in report.deltas if delta.finding.rule_id == rule_id),
        key=lambda delta: (_headline(delta.finding), delta.fingerprint),
    )


def _headline(
    finding: Finding,
) -> str:
    catalog = finding.catalog or "(unnamed catalog)"

    if finding.rule_id == "MC002" and finding.managers:
        return f"{catalog} on {finding.managers[0]}"

    if finding.rule_id == "MC003" and finding.storage:
        return f"{catalog} at {sanitize_uri(finding.storage)}"

    if finding.rule_id == "MC004" and finding.consumers:
        return f"{catalog} on {finding.consumers[0]}"

    return catalog


def _unverified_reason(
    finding: Finding,
    report: AuditReport,
) -> str:
    result = report.result
    unscanned = sorted(finding_scope(finding) - set(result.successful_environments))
    uncompared = unevaluated_for(finding, report.unevaluated)

    if not unscanned and not uncompared:
        return "Not re-checked: the finding does not record its environments."

    failed = {failure.environment for failure in result.failures}
    configured = set(result.configured_environments)

    reasons = []

    for environment in unscanned:
        if environment in failed:
            reasons.append(f"{environment} failed in this run")
        elif environment not in configured:
            reasons.append(f"{environment} is no longer configured")
        else:
            reasons.append(f"{environment} was not scanned")

    reasons.extend(
        f"{scope.environment} could not be compared ({scope.reason})"
        for scope in uncompared
    )

    return (
        f"Not re-checked because {'; '.join(reasons)}. It stays open until "
        "those environments can be checked again."
    )


def _checked_text(
    rule_result: RuleResult,
) -> str:
    singular, plural = RULE_METADATA[rule_result.rule_id]["checked"]

    return _plural(rule_result.checked, singular, plural)


def _rule_result_text(
    rule_result: RuleResult,
    counts: dict[FindingStatus, int],
) -> str:
    if not rule_result.evaluated:
        return "not evaluated"

    current = counts[FindingStatus.NEW] + counts[FindingStatus.ONGOING]

    text = _plural(current, "finding")

    if rule_result.partial:
        text = f"partially evaluated; {text}"

    if current:
        text += (
            f" ({counts[FindingStatus.NEW]} new, "
            f"{counts[FindingStatus.ONGOING]} ongoing)"
        )

    return (
        f"{text}; {counts[FindingStatus.RESOLVED]} resolved; "
        f"{counts[FindingStatus.UNVERIFIED]} unverified"
    )


# ---------------------------------------------------------------------------
# Terminal
# ---------------------------------------------------------------------------


def _field(
    label: str,
    text: str,
) -> list[str]:
    return textwrap.wrap(
        text,
        width=WIDTH,
        initial_indent=f"  {label:<8}  ",
        subsequent_indent=" " * 12,
        break_on_hyphens=False,
    ) or [f"  {label}"]


def _value(
    label: str,
    value,
) -> str:
    return f"  {label:<28}{value}"


def _finding_lines(
    delta: FindingDelta,
    report: AuditReport,
) -> list[str]:
    finding = delta.finding
    lines = [f"  - {_headline(finding)}"]

    if delta.status == FindingStatus.UNVERIFIED:
        lines.extend(
            textwrap.wrap(
                _unverified_reason(finding, report),
                width=WIDTH,
                initial_indent=" " * 6,
                subsequent_indent=" " * 6,
            )
        )
        return lines

    lines.extend(f"      {line}" for line in finding.evidence)

    if delta.status == FindingStatus.RESOLVED:
        lines.append(
            "      No longer detected; every environment it involves was "
            "scanned again."
        )
    elif finding.details:
        lines.extend(
            textwrap.wrap(
                sanitize_uri(finding.details),
                width=WIDTH,
                initial_indent=" " * 6,
                subsequent_indent=" " * 6,
                break_on_hyphens=False,
            )
        )

    return lines


def _status_section(
    status: FindingStatus,
    deltas: list[FindingDelta],
    report: AuditReport,
) -> list[str]:
    lines = ["", f"  {status.value} ({len(deltas)})", ""]

    for delta in deltas[:MAX_LISTED_FINDINGS]:
        lines.extend(_finding_lines(delta, report))

    if len(deltas) > MAX_LISTED_FINDINGS:
        lines.append(
            f"  - ... truncated {len(deltas) - MAX_LISTED_FINDINGS} "
            "additional finding(s)"
        )

    return lines


def _rule_section(
    report: AuditReport,
    rule_result: RuleResult,
    verbose: bool,
) -> list[str]:
    metadata = RULE_METADATA[rule_result.rule_id]
    deltas = _deltas_for_rule(report, rule_result.rule_id)
    counts = _status_counts(deltas)

    lines = [
        "",
        RULE_SEPARATOR,
        f"{rule_result.rule_id}  {metadata['name']}",
        RULE_SEPARATOR,
        "",
        *_field("Severity", metadata["severity"].value),
        *_field("Checks", metadata["checks"]),
        *_field("Matters", metadata["matters"]),
        *_field("Action", metadata["action"]),
    ]

    if rule_result.evaluated:
        lines.extend(
            _field("Checked", _checked_text(rule_result))
        )

    lines.extend(_field("Result", _rule_result_text(rule_result, counts)))

    for note in rule_result.notes:
        lines.extend(_field("Note", note))

    for status in STATUS_ORDER:
        matching = [delta for delta in deltas if delta.status == status]

        if not matching:
            continue

        if status == FindingStatus.ONGOING and not verbose:
            lines.extend(
                [
                    "",
                    f"  ONGOING ({len(matching)})",
                    "",
                    f"  {_plural(len(matching), 'unchanged finding')}. "
                    "Run with -v/--verbose to list them.",
                ]
            )
            continue

        lines.extend(_status_section(status, matching, report))

    return lines


def build_terminal_report(
    report: AuditReport,
    verbose: bool = False,
    selected_rules: list[str] | None = None,
) -> list[str]:
    result = report.result
    current = report.current_findings
    totals = _status_counts(report.deltas)
    previous = report.previous_run

    lines = [
        "",
        SEPARATOR,
        "MANAGED CATALOG AUDIT".center(WIDTH).rstrip(),
        SEPARATOR,
        "",
        "RUN",
        "",
        _value("Run ID", report.run_id),
        _value("Completed", _format_time(report.completed_at)),
        _value(
            "Previous complete run",
            (
                f"{previous.run_id} ({_format_time(previous.completed_at)})"
                if previous
                else "none"
            ),
        ),
        "",
        "SCAN",
        "",
        _value("Status", result.status),
        _value("Environments configured", result.configured_count),
        _value("Environments scanned", len(result.successful_environments)),
        _value("Environments failed", len(result.failures)),
        _value("Catalogs discovered", len(result.inventory)),
    ]

    if result.failures:
        lines.extend(["", "FAILED ENVIRONMENTS", ""])
        lines.extend(
            f"  - {failure.environment}: {_describe_failure(failure)}"
            for failure in result.failures
        )

    lines.extend(
        [
            "",
            "FINDINGS",
            "",
            _value("Current findings", len(current)),
            *(
                _value(
                    f"  {severity.value}",
                    sum(1 for finding in current if finding.severity == severity),
                )
                for severity in Severity
            ),
            "",
            "CHANGES SINCE PREVIOUS COMPLETE RUN",
            "",
            _value("NEW", totals[FindingStatus.NEW]),
            _value("RESOLVED", totals[FindingStatus.RESOLVED]),
            _value("UNVERIFIED", totals[FindingStatus.UNVERIFIED]),
            "",
        ]
    )

    ongoing = totals[FindingStatus.ONGOING]

    if previous is None:
        lines.append("  No previous complete run, so every current finding is NEW.")
    elif ongoing:
        lines.append(
            f"  {_plural(ongoing, 'ongoing finding')} "
            f"{'is' if ongoing == 1 else 'are'} unchanged."
        )
    else:
        lines.append("  No ongoing findings.")

    lines.extend(
        ["", "RULES", "", f"  {'Rule':<5}  {'Check':<50}{'Findings':>14}"]
    )

    for rule_result in report.rule_results:
        rule_counts = _status_counts(
            _deltas_for_rule(report, rule_result.rule_id)
        )
        if rule_result.evaluated:
            outcome = str(
                rule_counts[FindingStatus.NEW] + rule_counts[FindingStatus.ONGOING]
            )

            if rule_result.partial:
                outcome += " (partial)"
        else:
            outcome = "not evaluated"

        lines.append(
            f"  {rule_result.rule_id}  "
            f"{_rule_name(rule_result.rule_id):<50}{outcome:>14}"
        )

    shown = report.rule_results

    if selected_rules:
        shown = tuple(
            rule_result
            for rule_result in report.rule_results
            if get_rule_key(rule_result.rule_id) in selected_rules
        )
        lines.extend(
            [
                "",
                "  Rule details below are limited to "
                f"{', '.join(selected_rules)} (--rule).",
            ]
        )

    for rule_result in shown:
        lines.extend(_rule_section(report, rule_result, verbose))

    return lines


def print_terminal_report(
    report: AuditReport,
    verbose: bool = False,
    selected_rules: list[str] | None = None,
) -> None:
    for line in build_terminal_report(report, verbose, selected_rules):
        print(line)


def print_report_files(
    local_paths: list[str],
    output_uri: str | None,
    durable_paths: list[str] | None = None,
    durable_error: str | None = None,
) -> None:
    lines = [
        "",
        RULE_SEPARATOR,
        "",
        "REPORT FILES",
        "",
        "  Local copies, ephemeral (removed with the driver pod)",
        *(f"  - {path}" for path in local_paths),
        "",
        "  Durable copies",
    ]

    if output_uri is None:
        lines.append("  - not configured (set reports.output-uri in application.conf)")
    elif durable_error is not None:
        lines.append(
            f"  - FAILED writing under {sanitize_uri(output_uri)}: {durable_error}"
        )
    else:
        lines.extend(f"  - {path}" for path in durable_paths or [])

    lines.extend(
        [
            "",
            "AUDIT HISTORY (persistent)",
            "",
            f"  - {RUNS_TABLE}",
            f"  - {FINDINGS_TABLE}",
            SEPARATOR,
        ]
    )

    for line in lines:
        print(line)


# ---------------------------------------------------------------------------
# Report files
# ---------------------------------------------------------------------------


FINDING_HEADERS = [
    "rule_id",
    "severity",
    "lifecycle_status",
    "title",
    "catalog",
    "storage",
    "managers",
    "consumers",
    "evidence",
    "details",
    "impact",
    "recommendation",
    "finding_fingerprint",
]


def sanitize_inventory(
    inventory: pl.DataFrame,
) -> pl.DataFrame:
    """Replace credential columns with their state; strip userinfo/query from URIs."""
    columns = []

    for name, dtype in inventory.schema.items():
        if is_sensitive_column(name):
            columns.append(
                pl.col(name)
                .map_elements(
                    lambda value: credential_state(str(value)),
                    return_dtype=pl.String,
                )
                .alias(f"{name}_state")
            )
        elif dtype == pl.String:
            columns.append(
                pl.col(name).map_elements(sanitize_uri, return_dtype=pl.String)
            )
        else:
            columns.append(pl.col(name))

    return inventory.select(columns)


def findings_csv(
    report: AuditReport,
) -> str:
    rows = [
        {
            "rule_id": delta.finding.rule_id,
            "severity": delta.finding.severity.value,
            "lifecycle_status": delta.status.value,
            "title": delta.finding.title,
            "catalog": delta.finding.catalog,
            "storage": sanitize_uri(delta.finding.storage),
            "managers": ", ".join(delta.finding.managers),
            "consumers": ", ".join(delta.finding.consumers),
            "evidence": " | ".join(delta.finding.evidence),
            "details": sanitize_uri(delta.finding.details),
            "impact": delta.finding.impact,
            "recommendation": delta.finding.recommendation,
            "finding_fingerprint": delta.fingerprint,
        }
        for delta in sorted(
            report.deltas,
            key=lambda delta: (
                delta.finding.rule_id,
                delta.status.value,
                _headline(delta.finding),
            ),
        )
    ]

    if rows:
        frame = pl.DataFrame(rows).select(FINDING_HEADERS)
    else:
        frame = pl.DataFrame(schema={header: pl.String for header in FINDING_HEADERS})

    return frame.write_csv()


def inventory_csv(
    inventory: pl.DataFrame,
) -> str:
    return sanitize_inventory(inventory).write_csv()


def markdown_report(
    report: AuditReport,
) -> str:
    result = report.result
    current = report.current_findings
    totals = _status_counts(report.deltas)
    previous = report.previous_run
    severities = ", ".join(
        f"{sum(1 for finding in current if finding.severity == severity)} "
        f"{severity.value}"
        for severity in Severity
    )

    lines = [
        "# Managed Catalog Audit",
        "",
        "| | |",
        "|---|---|",
        f"| Run ID | `{report.run_id}` |",
        f"| Completed | {_format_time(report.completed_at)} |",
        (
            f"| Previous complete run | `{previous.run_id}` "
            f"({_format_time(previous.completed_at)}) |"
            if previous
            else "| Previous complete run | none |"
        ),
        f"| Scan status | {result.status} |",
        (
            f"| Environments configured / scanned / failed | "
            f"{result.configured_count} / {len(result.successful_environments)} "
            f"/ {len(result.failures)} |"
        ),
        f"| Catalogs discovered | {len(result.inventory)} |",
        f"| Current findings | {len(current)} ({severities}) |",
        (
            f"| Changes | {totals[FindingStatus.NEW]} new, "
            f"{totals[FindingStatus.RESOLVED]} resolved, "
            f"{totals[FindingStatus.UNVERIFIED]} unverified, "
            f"{totals[FindingStatus.ONGOING]} ongoing |"
        ),
        "",
    ]

    if result.failures:
        lines.extend(["## Failed environments", ""])
        lines.extend(
            f"- **{failure.environment}**: {_describe_failure(failure)}"
            for failure in result.failures
        )
        lines.append("")

    lines.extend(
        [
            "## Rules",
            "",
            "| Rule | Name | Severity | Result |",
            "|---|---|---|---|",
        ]
    )

    for rule_result in report.rule_results:
        metadata = RULE_METADATA[rule_result.rule_id]
        counts = _status_counts(_deltas_for_rule(report, rule_result.rule_id))
        lines.append(
            f"| {rule_result.rule_id} | {metadata['name']} | "
            f"{metadata['severity'].value} | {_rule_result_text(rule_result, counts)} |"
        )

    for rule_result in report.rule_results:
        metadata = RULE_METADATA[rule_result.rule_id]
        deltas = _deltas_for_rule(report, rule_result.rule_id)
        counts = _status_counts(deltas)

        lines.extend(
            [
                "",
                f"## {rule_result.rule_id} - {metadata['name']}",
                "",
                f"- **Severity:** {metadata['severity'].value}",
                f"- **Checks:** {metadata['checks']}",
                f"- **Why it matters:** {metadata['matters']}",
                f"- **Action:** {metadata['action']}",
            ]
        )

        if rule_result.evaluated:
            lines.append(f"- **Checked:** {_checked_text(rule_result)}")

        lines.append(f"- **Result:** {_rule_result_text(rule_result, counts)}")
        lines.extend(f"- **Note:** {note}" for note in rule_result.notes)

        for status in STATUS_ORDER:
            matching = [delta for delta in deltas if delta.status == status]

            if not matching:
                continue

            lines.extend(["", f"### {status.value} ({len(matching)})", ""])

            for delta in matching:
                lines.append(f"- `{_headline(delta.finding)}`")

                if status == FindingStatus.UNVERIFIED:
                    lines.append(f"  - {_unverified_reason(delta.finding, report)}")
                    continue

                lines.extend(f"  - {line}" for line in delta.finding.evidence)

                if delta.finding.details:
                    lines.append(f"  - {sanitize_uri(delta.finding.details)}")

    lines.append("")

    return "\n".join(lines)


def build_report_files(
    report: AuditReport,
) -> dict[str, str]:
    return {
        DEFAULT_FINDINGS_FILE: findings_csv(report),
        DEFAULT_INVENTORY_FILE: inventory_csv(report.result.inventory),
        DEFAULT_MARKDOWN_FILE: markdown_report(report),
    }


def durable_report_location(
    output_uri: str,
    completed_at: datetime,
    run_id: str,
) -> str:
    day = completed_at.astimezone(timezone.utc).strftime("%Y-%m-%d")

    return f"{output_uri.rstrip('/')}/{day}/{run_id}"
