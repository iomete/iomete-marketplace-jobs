from string import ascii_uppercase
from urllib.parse import unquote, urlparse

import polars as pl

from models import Finding, RuleResult, Severity, UnevaluatedScope
from redaction import is_masked, sanitize_uri

SYSTEM_CATALOGS = {"spark_catalog"}

RULE_IDS = ("MC001", "MC002", "MC003", "MC004")


def _require_columns(
    inventory: pl.DataFrame,
    rule_id: str,
    columns: set[str],
) -> None:
    missing = columns - set(inventory.columns)

    if missing:
        raise ValueError(
            f"{rule_id} cannot run because inventory is missing "
            f"required columns: {', '.join(sorted(missing))}"
        )


def _internal_catalogs(
    inventory: pl.DataFrame,
) -> pl.DataFrame:
    _require_columns(
        inventory,
        "internal catalog rules",
        {
            "name",
            "catalogType_classification",
            "env_name",
        },
    )

    internal = inventory.filter(pl.col("catalogType_classification") == "internal")

    return internal.filter(
        pl.col("name").is_not_null() & ~pl.col("name").is_in(list(SYSTEM_CATALOGS))
    )


# ---------------------------------------------------------------------------
# MC001
# ---------------------------------------------------------------------------


def find_multiple_managers(
    inventory: pl.DataFrame,
) -> list[Finding]:
    """
    MC001: Catalog ownership conflict.

    Detect the same catalog being managed internally
    by more than one IOMETE environment.
    """
    return list(evaluate_multiple_managers(inventory).findings)


def evaluate_multiple_managers(
    inventory: pl.DataFrame,
) -> RuleResult:
    internal = _internal_catalogs(inventory)
    has_storage = "lakehouseDir" in internal.columns

    storage_by_catalog: dict[str, dict[str, str | None]] = {}

    for row in internal.iter_rows(named=True):
        storages = storage_by_catalog.setdefault(row["name"], {})
        storage = row["lakehouseDir"] if has_storage else None

        if storages.get(row["env_name"]) is None:
            storages[row["env_name"]] = storage

    findings = []

    for catalog in sorted(storage_by_catalog):
        storages = storage_by_catalog[catalog]

        if len(storages) <= 1:
            continue

        managers = tuple(sorted(storages))

        findings.append(
            Finding(
                rule_id="MC001",
                severity=Severity.HIGH,
                title="Catalog is managed internally by multiple instances",
                catalog=catalog,
                managers=managers,
                evidence=tuple(
                    f"{manager}: "
                    f"{sanitize_uri(storages[manager]) or 'storage not reported'}"
                    for manager in managers
                ),
                details=(
                    f"Catalog '{catalog}' is configured as internal on "
                    f"{len(managers)} environments: {', '.join(managers)}. "
                    f"{_storage_comparison(storages.values())}"
                ),
                impact=(
                    "A managed catalog should normally have one "
                    "authoritative IOMETE manager. Multiple internal "
                    "managers make catalog ownership ambiguous."
                ),
                recommendation=(
                    "Confirm which IOMETE environment is the "
                    "authoritative manager for this catalog. Keep the "
                    "catalog internal on that environment and configure "
                    "other environments that need access to consume it "
                    "as an external catalog."
                ),
            )
        )

    return RuleResult(
        rule_id="MC001",
        findings=tuple(findings),
        checked=len(storage_by_catalog),
    )


def _storage_comparison(
    storages,
) -> str:
    normalized = [_normalize_storage(storage) for storage in storages]

    if any(storage is None for storage in normalized):
        return "Not every environment reports a storage location."

    if len(set(normalized)) == 1:
        return (
            "All of them use the same storage location, so they manage "
            "the same data."
        )

    return (
        "They use different storage locations, so this may be separate "
        "catalogs that share a name."
    )


# ---------------------------------------------------------------------------
# MC002
# ---------------------------------------------------------------------------


def _internal_uri_error(
    catalog: str,
    uri: object,
) -> str | None:
    """
    Validate the structural relationship between an internal
    REST catalog and its configured properties_uri.

    Return an error message when inconsistent.
    Return None when valid.
    """
    if not isinstance(uri, str) or not uri.strip():
        return "Internal REST catalog has no properties_uri."

    uri = uri.strip()
    parsed = urlparse(uri)

    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return (
            "Internal REST catalog has a malformed properties_uri. "
            "Expected an HTTP(S) URI."
        )

    path = parsed.path.rstrip("/")

    segments = [unquote(segment) for segment in path.split("/") if segment]

    if len(segments) < 3:
        return (
            "Internal REST catalog URI does not contain the expected "
            "'/internal/catalogs/<catalog-name>' path."
        )

    scope, resource, uri_catalog = segments[-3:]

    if scope != "internal" or resource != "catalogs":
        return (
            "Internal catalog URI does not point to an " "'/internal/catalogs/' path."
        )

    if uri_catalog != catalog:
        return (
            f"Catalog name mismatch: configuration name is '{catalog}' "
            f"but properties_uri points to '{uri_catalog}'."
        )

    return None


def find_internal_uri_inconsistency(
    inventory: pl.DataFrame,
) -> list[Finding]:
    return list(evaluate_internal_uri_inconsistency(inventory).findings)


def evaluate_internal_uri_inconsistency(
    inventory: pl.DataFrame,
) -> RuleResult:
    """
    MC002: Internal REST catalog URI consistency.

    Validate that internal Iceberg REST catalogs have a valid
    properties_uri whose catalog path matches the configured
    catalog name.

    Shared lakehouseDir values are deliberately not evaluated
    by this rule because real environment data showed that
    multiple legitimate catalogs can share the same base bucket.
    """
    required_columns = {
        "name",
        "catalogType_type",
        "catalogType_subtype",
        "catalogType_classification",
        "properties_uri",
        "env_name",
    }

    _require_columns(
        inventory,
        "MC002",
        required_columns,
    )

    candidates = inventory.filter(
        (pl.col("catalogType_classification") == "internal")
        & (pl.col("catalogType_type") == "iceberg")
        & (pl.col("catalogType_subtype") == "rest")
        & pl.col("name").is_not_null()
        & ~pl.col("name").is_in(list(SYSTEM_CATALOGS))
    ).select(
        [
            "env_name",
            "name",
            "properties_uri",
        ]
    )
    findings = []

    for row in candidates.iter_rows(named=True):
        catalog = row["name"]
        environment = row["env_name"]
        uri = row["properties_uri"]

        error = _internal_uri_error(
            catalog,
            uri,
        )

        if error is None:
            continue

        findings.append(
            Finding(
                rule_id="MC002",
                severity=Severity.HIGH,
                title="Internal REST catalog URI is inconsistent",
                catalog=catalog,
                managers=(environment,),
                evidence=(
                    f"{environment}: properties_uri "
                    f"{sanitize_uri(uri) if uri else 'not set'}",
                ),
                details=error,
                impact=(
                    "An inconsistent internal REST catalog URI can "
                    "cause the catalog configuration to reference the "
                    "wrong catalog endpoint or prevent the catalog from "
                    "being resolved correctly."
                ),
                recommendation=(
                    "Review the internal catalog configuration and "
                    "ensure properties_uri points to the expected "
                    "'/internal/catalogs/<catalog-name>' endpoint for "
                    "this catalog."
                ),
            )
        )

    return RuleResult(
        rule_id="MC002",
        findings=tuple(findings),
        checked=candidates.height,
    )


# ---------------------------------------------------------------------------
# MC003
# ---------------------------------------------------------------------------

# Catalog properties that may change the credential in use, so the listed
# access key may not identify it. Matched in any letter case, because the
# header.* property becomes an HTTP header and header names ignore case.
CREDENTIAL_PROPERTIES = (
    "s3.access-key-id",
    "client.credentials-provider",
    "header.X-Iceberg-Access-Delegation",
)

CREDENTIAL_PROPERTY_COLUMNS = {
    f"properties_{name}".lower() for name in CREDENTIAL_PROPERTIES
}

MASKED_BY_API = "masked by the catalog API"
NO_ACCESS_KEY = "no access key on the catalog"
NO_ENDPOINT = "no endpoint on the catalog"
CREDENTIAL_PROPERTY = "a catalog property may change the effective credential"

UNAVAILABLE_REASONS = (MASKED_BY_API, NO_ACCESS_KEY, NO_ENDPOINT, CREDENTIAL_PROPERTY)


def find_access_key_variation(
    inventory: pl.DataFrame,
) -> list[Finding]:
    return list(evaluate_access_key_variation(inventory).findings)


def evaluate_access_key_variation(
    inventory: pl.DataFrame,
) -> RuleResult:
    """
    MC003: Storage credential consistency.

    Detect the same catalog/storage using multiple
    object-storage access keys.

    This configuration is supported, so findings are
    recommendations rather than failures.
    """
    required_columns = {
        "name",
        "lakehouseDir",
        "env_name",
    }

    _require_columns(
        inventory,
        "MC003",
        required_columns,
    )

    # The API omits these columns entirely when no catalog has credentials.
    inventory = inventory.with_columns(
        [
            pl.lit(None, dtype=pl.Utf8).alias(column)
            for column in ("credentials_endpoint", "credentials_accessKey")
            if column not in inventory.columns
        ]
    )

    candidates = inventory.filter(
        pl.col("name").is_not_null()
        & pl.col("lakehouseDir").is_not_null()
        & ~pl.col("name").is_in(list(SYSTEM_CATALOGS))
    )

    # Grouped by the same normalized (catalog, storage) pair that forms the
    # MC003 fingerprint, so one location can never yield two findings.
    locations: dict[tuple[str, str], dict[str, dict[str, set[str]]]] = {}
    unavailable: dict[tuple[str, str], dict[str, str]] = {}

    for row in candidates.iter_rows(named=True):
        location = (row["name"], _normalize_storage(row["lakehouseDir"]) or "")
        reason = _unavailable_credential_reason(row)

        if reason is not None:
            # A catalog without a storage location (for example JDBC) has no
            # object-storage credential to compare, so it is not a gap.
            if location[1]:
                unavailable.setdefault(location, {})[row["env_name"]] = reason
            continue

        endpoint = row["credentials_endpoint"].strip().rstrip("/")

        locations.setdefault(location, {}).setdefault(endpoint, {}).setdefault(
            row["credentials_accessKey"], set()
        ).add(row["env_name"])

    unevaluated = _unevaluated_scopes(locations, unavailable)

    findings = []
    checked = 0

    for (catalog, storage), endpoints in sorted(locations.items()):
        varying = {}

        for endpoint, environments_by_key in sorted(endpoints.items()):
            environments = set().union(*environments_by_key.values())

            if len(environments) <= 1:
                continue

            checked += 1

            if len(environments_by_key) > 1:
                varying[endpoint] = environments_by_key

        if not varying:
            continue

        environments = sorted(
            {
                environment
                for environments_by_key in varying.values()
                for group in environments_by_key.values()
                for environment in group
            }
        )
        key_count = len(
            {
                key
                for environments_by_key in varying.values()
                for key in environments_by_key
            }
        )

        findings.append(
            Finding(
                rule_id="MC003",
                severity=Severity.RECOMMENDATION,
                title=("Multiple storage access keys are used " "for the same catalog"),
                catalog=catalog,
                storage=storage,
                consumers=tuple(environments),
                evidence=_key_group_evidence(varying)
                + tuple(
                    f"Not compared: {scope.environment} ({scope.reason})"
                    for scope in unevaluated
                    if (scope.catalog, scope.storage) == (catalog, storage)
                ),
                details=(
                    f"Catalog '{catalog}' uses "
                    f"{key_count} different storage "
                    f"access keys across {len(environments)} "
                    f"environments: {', '.join(environments)}."
                ),
                impact=(
                    "This configuration is supported and is not "
                    "considered a failure. Using multiple credentials "
                    "can make credential management and rotation more "
                    "complex."
                ),
                recommendation=(
                    "No immediate remediation is required. Where "
                    "practical, standardize the storage credential "
                    "used by environments accessing the same catalog."
                ),
            )
        )

    shared = {
        location
        for location in set(locations) | set(unavailable)
        if len(_environments_at(location, locations, unavailable)) > 1
    }
    limited = {(scope.catalog, scope.storage) for scope in unevaluated}

    # Unavailable identities count as neither equal nor different, so without a
    # single comparison the rule has not run rather than found nothing.
    evaluated = checked > 0 or not limited

    return RuleResult(
        rule_id="MC003",
        findings=tuple(findings),
        checked=checked,
        evaluated=evaluated,
        notes=_credential_notes(evaluated, shared, limited, unevaluated),
        unevaluated=unevaluated,
    )


def _unavailable_credential_reason(
    row: dict,
) -> str | None:
    """Why the row's access key cannot identify the credential in use, if it cannot."""
    if any(
        value is not None and column.lower() in CREDENTIAL_PROPERTY_COLUMNS
        for column, value in row.items()
    ):
        return CREDENTIAL_PROPERTY

    key = row["credentials_accessKey"]
    endpoint = row["credentials_endpoint"]

    if key is None:
        return NO_ACCESS_KEY

    if is_masked(key) or is_masked(endpoint):
        return MASKED_BY_API

    # Keys are only compared under the same endpoint, and a missing one could
    # resolve to a different endpoint in each environment.
    if endpoint is None or not endpoint.strip():
        return NO_ENDPOINT

    return None


def _environments_at(
    location: tuple[str, str],
    locations: dict[tuple[str, str], dict[str, dict[str, set[str]]]],
    unavailable: dict[tuple[str, str], dict[str, str]],
) -> set[str]:
    environments = set(unavailable.get(location, {}))

    for environments_by_key in locations.get(location, {}).values():
        for group in environments_by_key.values():
            environments |= group

    return environments


def _unevaluated_scopes(
    locations: dict[tuple[str, str], dict[str, dict[str, set[str]]]],
    unavailable: dict[tuple[str, str], dict[str, str]],
) -> tuple[UnevaluatedScope, ...]:
    """Environments not compared at a location that another environment shares."""
    return tuple(
        UnevaluatedScope(
            rule_id="MC003",
            catalog=catalog,
            storage=storage,
            environment=environment,
            reason=reason,
        )
        for (catalog, storage), reasons in sorted(unavailable.items())
        if len(_environments_at((catalog, storage), locations, unavailable)) > 1
        for environment, reason in sorted(reasons.items())
    )


def _credential_notes(
    evaluated: bool,
    shared: set[tuple[str, str]],
    limited: set[tuple[str, str]],
    unevaluated: tuple[UnevaluatedScope, ...],
) -> tuple[str, ...]:
    if not limited:
        return ()

    counts = (
        f"Shared storage locations: {len(shared)}; not fully compared: "
        f"{len(limited)}. Environments not compared at one or more of them: "
        f"{len({scope.environment for scope in unevaluated})}."
    )

    if evaluated:
        notes = [
            "Partially evaluated: the effective credential identity was "
            "unavailable for some environments, which count as neither matching "
            f"nor different. {counts}"
        ]
    else:
        notes = [
            "Not evaluated: insufficient credential identity. No shared storage "
            "location had two environments with an available credential "
            f"identity. {counts}"
        ]

    for reason in UNAVAILABLE_REASONS:
        environments = sorted(
            {scope.environment for scope in unevaluated if scope.reason == reason}
        )

        if environments:
            notes.append(f"Not compared ({reason}): {', '.join(environments)}.")

    return tuple(notes)


def _key_group_evidence(
    varying: dict[str, dict[str, set[str]]],
) -> tuple[str, ...]:
    """Describe which environments share a key without revealing any key value."""
    evidence = []

    for endpoint, environments_by_key in varying.items():
        evidence.append(f"Endpoint: {sanitize_uri(endpoint)}")

        groups = sorted(
            (sorted(environments), key == "")
            for key, environments in environments_by_key.items()
        )
        key_index = 0

        for environments, no_key in groups:
            if no_key:
                label = "No access key"
            else:
                label = f"Key {_key_label(key_index)}"
                key_index += 1

            evidence.append(f"{label}: {', '.join(environments)}")

    return tuple(evidence)


def _key_label(
    index: int,
) -> str:
    return ascii_uppercase[index] if index < len(ascii_uppercase) else str(index + 1)


# ---------------------------------------------------------------------------
# MC004
# ---------------------------------------------------------------------------


def _external_target(
    uri: object,
) -> tuple[str | None, str | None]:
    """
    Extract the target catalog name from an external REST catalog URI.

    Example:

        https://cp.example.com/catalogs/finance
                                      ^^^^^^^
                                      target

    Returns:
        (target_name, None) when the URI can be parsed.
        (None, error_message) when it cannot.
    """
    if not isinstance(uri, str) or not uri.strip():
        return (
            None,
            "External REST catalog has no properties_uri.",
        )

    parsed = urlparse(uri.strip())

    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return (
            None,
            (
                "External REST catalog has a malformed "
                "properties_uri. Expected an HTTP(S) URI."
            ),
        )

    segments = [
        unquote(segment) for segment in parsed.path.rstrip("/").split("/") if segment
    ]

    if len(segments) < 2 or segments[-2] != "catalogs":
        return (
            None,
            (
                "External REST catalog URI does not contain the "
                "expected '/catalogs/<catalog-name>' path."
            ),
        )

    return segments[-1], None


def _normalize_storage(storage: object) -> str | None:
    """Normalize an object-storage location for catalog comparison."""
    if not isinstance(storage, str) or not storage.strip():
        return None

    return storage.strip().rstrip("/")


def find_unresolved_external_catalogs(
    inventory: pl.DataFrame,
    environment_hosts: dict[str, str] | None = None,
) -> list[Finding]:
    return list(
        evaluate_unresolved_external_catalogs(inventory, environment_hosts).findings
    )


def _target_host_evidence(
    uri: str,
    environment_hosts: dict[str, str] | None,
) -> tuple[str, ...]:
    host = urlparse(uri.strip()).hostname

    if not host:
        return ()

    if not environment_hosts:
        return (f"Target host: {host}",)

    environment = environment_hosts.get(host.lower())

    if environment is None:
        return (f"Target host: {host} (not the host of any configured environment)",)

    return (f"Target host: {host} (configured environment {environment})",)


def evaluate_unresolved_external_catalogs(
    inventory: pl.DataFrame,
    environment_hosts: dict[str, str] | None = None,
) -> RuleResult:
    """
    MC004: External managed catalog target validation.

    Validate that an external Iceberg REST catalog can be mapped
    back to an internal Iceberg REST catalog discovered somewhere
    in the complete scanned inventory.

    Resolution uses two pieces of information:

        1. Target catalog name parsed from properties_uri.
        2. lakehouseDir.

    Example:

        External configuration:
            env_name       = a2
            name           = finance_alias
            properties_uri = https://cp.example/catalogs/finance
            lakehouseDir   = s3://finance-bucket/

        Internal configuration:
            env_name       = a3
            name           = finance
            lakehouseDir   = s3://finance-bucket/

    This is considered resolved even though the local external
    alias "finance_alias" differs from the target name "finance".

    Important:

    - The external catalog's local name does NOT need to match
      the target catalog name.
    - JDBC catalogs are outside the scope of this rule.
    - Non-Iceberg catalogs are outside the scope.
    - MC001 separately handles cases where several environments
      internally manage the same catalog.
    """
    required_columns = {
        "name",
        "lakehouseDir",
        "catalogType_type",
        "catalogType_subtype",
        "catalogType_classification",
        "properties_uri",
        "env_name",
    }

    _require_columns(
        inventory,
        "MC004",
        required_columns,
    )

    external = inventory.filter(
        (pl.col("catalogType_classification") == "external")
        & (pl.col("catalogType_type") == "iceberg")
        & (pl.col("catalogType_subtype") == "rest")
        & pl.col("name").is_not_null()
        & ~pl.col("name").is_in(list(SYSTEM_CATALOGS))
    ).select(
        [
            "env_name",
            "name",
            "lakehouseDir",
            "properties_uri",
        ]
    )

    internal = inventory.filter(
        (pl.col("catalogType_classification") == "internal")
        & (pl.col("catalogType_type") == "iceberg")
        & (pl.col("catalogType_subtype") == "rest")
        & pl.col("name").is_not_null()
        & ~pl.col("name").is_in(list(SYSTEM_CATALOGS))
    ).select(
        [
            "env_name",
            "name",
            "lakehouseDir",
        ]
    )

    findings = []

    for row in external.iter_rows(named=True):
        consumer = row["env_name"]
        external_name = row["name"]
        storage = row["lakehouseDir"]
        uri = row["properties_uri"]
        shown_storage = sanitize_uri(storage) if storage else "not set"
        shown_uri = sanitize_uri(uri) if uri else "not set"

        target_name, uri_error = _external_target(uri)

        # ---------------------------------------------------------------
        # Case 1:
        # The external URI itself cannot tell us what catalog it targets.
        # ---------------------------------------------------------------

        if uri_error is not None:
            findings.append(
                Finding(
                    rule_id="MC004",
                    severity=Severity.HIGH,
                    title=("External REST catalog target " "cannot be resolved"),
                    catalog=external_name,
                    storage=storage,
                    consumers=(consumer,),
                    evidence=(
                        f"properties_uri: {shown_uri}",
                        f"Storage: {shown_storage}",
                    ),
                    details=uri_error,
                    impact=(
                        "The external catalog does not provide a "
                        "usable REST catalog target, so the audit "
                        "cannot verify that it references a managed "
                        "catalog present in the scanned IOMETE "
                        "environments."
                    ),
                    recommendation=(
                        "Review properties_uri and ensure it points "
                        "to the expected "
                        "'/catalogs/<catalog-name>' endpoint."
                    ),
                )
            )

            continue

        # ---------------------------------------------------------------
        # Find every internal catalog whose NAME matches the target
        # extracted from the external URI.
        # ---------------------------------------------------------------

        target_candidates = internal.filter(pl.col("name") == target_name)

        # ---------------------------------------------------------------
        # Then determine whether one of those candidates also has the
        # same storage location.
        #
        # We deliberately do NOT resolve solely by storage because the
        # real inventory showed that legitimate catalogs may share a
        # common base lakehouse directory.
        # ---------------------------------------------------------------

        normalized_storage = _normalize_storage(storage)

        if normalized_storage is None:
            storage_matches = target_candidates.head(0)
        else:
            storage_matches = target_candidates.filter(
                pl.col("lakehouseDir")
                .map_elements(_normalize_storage, return_dtype=pl.String)
                == normalized_storage
            )

        # ---------------------------------------------------------------
        # Happy path.
        #
        # URI target exists AND storage agrees.
        # ---------------------------------------------------------------

        if not storage_matches.is_empty():
            continue

        # ---------------------------------------------------------------
        # Case 2:
        # Nothing internal has the catalog name referenced by the URI.
        # ---------------------------------------------------------------

        host_evidence = _target_host_evidence(uri, environment_hosts)

        if target_candidates.is_empty():
            details = (
                f"External catalog '{external_name}' on "
                f"'{consumer}' points to target catalog "
                f"'{target_name}', but no internal Iceberg REST "
                "catalog with that name was found in the scanned "
                "inventory."
            )

            evidence = (
                f"Target catalog: {target_name}",
                *host_evidence,
                f"Storage: {shown_storage}",
                f"properties_uri: {shown_uri}",
            )

            recommendation = (
                "Confirm that the target managed catalog exists "
                "in one of the environments included in the audit "
                "and that the external catalog points to the "
                "intended target."
            )

        # ---------------------------------------------------------------
        # Case 3:
        # Catalog name exists internally, but storage does not agree.
        # ---------------------------------------------------------------

        else:
            candidate_evidence = tuple(
                (
                    f"Internal candidate: {candidate['env_name']} "
                    f"{candidate['name']} at "
                    f"{sanitize_uri(candidate['lakehouseDir']) or 'storage not set'}"
                )
                for candidate in target_candidates.select(
                    "env_name",
                    "name",
                    "lakehouseDir",
                ).iter_rows(named=True)
            )

            details = (
                f"External catalog '{external_name}' on "
                f"'{consumer}' points to target catalog "
                f"'{target_name}', and internal catalogs with "
                "that name exist, but none use the external "
                f"catalog's configured storage {shown_storage!r}."
            )

            evidence = (
                f"Target catalog: {target_name}",
                *host_evidence,
                f"External storage: {shown_storage}",
                *candidate_evidence,
            )

            recommendation = (
                "Verify that the external catalog points to the "
                "intended managed catalog and that its "
                "lakehouseDir matches the authoritative internal "
                "catalog."
            )

        findings.append(
            Finding(
                rule_id="MC004",
                severity=Severity.HIGH,
                title=("External REST catalog target " "cannot be resolved"),
                catalog=external_name,
                storage=storage,
                consumers=(consumer,),
                evidence=evidence,
                details=details,
                impact=(
                    "An external managed catalog should resolve "
                    "to an authoritative internal catalog in the "
                    "scanned IOMETE topology. An unresolved target "
                    "can indicate a stale, incorrect, or incomplete "
                    "cross-environment catalog configuration."
                ),
                recommendation=recommendation,
            )
        )

    return RuleResult(
        rule_id="MC004",
        findings=tuple(findings),
        checked=external.height,
    )


# ---------------------------------------------------------------------------
# Run all rules
# ---------------------------------------------------------------------------


def run_rules(
    inventory: pl.DataFrame,
    environment_hosts: dict[str, str] | None = None,
) -> list[RuleResult]:
    if inventory.is_empty():
        return [
            RuleResult(
                rule_id=rule_id,
                evaluated=False,
                notes=("No catalogs were collected, so there was nothing to check.",),
            )
            for rule_id in RULE_IDS
        ]

    return [
        evaluate_multiple_managers(inventory),
        evaluate_internal_uri_inconsistency(inventory),
        evaluate_access_key_variation(inventory),
        evaluate_unresolved_external_catalogs(inventory, environment_hosts),
    ]
