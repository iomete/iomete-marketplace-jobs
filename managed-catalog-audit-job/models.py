from dataclasses import dataclass, field
from enum import Enum

import polars as pl


class Severity(str, Enum):
    HIGH = "HIGH"
    WARNING = "WARNING"
    RECOMMENDATION = "RECOMMENDATION"


@dataclass(frozen=True)
class ScanFailure:
    environment: str
    error_type: str
    message: str
    is_auth_failure: bool = False
    credential_reference: str | None = None


@dataclass(frozen=True)
class InventoryResult:
    inventory: pl.DataFrame
    configured_count: int
    successful_environments: tuple[str, ...] = ()
    failures: tuple[ScanFailure, ...] = ()
    # Lower-cased host of each configured environment's uri, mapped to its name.
    environment_hosts: dict[str, str] = field(default_factory=dict)

    @property
    def status(self) -> str:
        return "COMPLETE" if not self.failures else "PARTIAL"

    @property
    def configured_environments(self) -> tuple[str, ...]:
        failed = tuple(failure.environment for failure in self.failures)

        return tuple(sorted(set(self.successful_environments) | set(failed)))


@dataclass(frozen=True)
class Finding:
    rule_id: str
    severity: Severity
    title: str
    catalog: str | None = None
    storage: str | None = None
    managers: tuple[str, ...] = ()
    consumers: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()
    details: str = ""
    impact: str = ""
    recommendation: str = ""


@dataclass(frozen=True)
class UnevaluatedScope:
    """A scanned environment that a rule could not evaluate at one location."""

    rule_id: str
    catalog: str | None
    storage: str | None
    environment: str
    reason: str


@dataclass(frozen=True)
class RuleResult:
    rule_id: str
    findings: tuple[Finding, ...] = ()
    checked: int = 0
    evaluated: bool = True
    notes: tuple[str, ...] = ()
    unevaluated: tuple[UnevaluatedScope, ...] = ()

    @property
    def partial(self) -> bool:
        return self.evaluated and bool(self.unevaluated)
