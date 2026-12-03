# Managed Catalog Audit

Audits managed Iceberg REST catalog configuration across a set of IOMETE environments and reports
cross-environment inconsistencies: catalogs claimed as internal by more than one environment,
internal catalog URIs that don't point where they should, storage credentials that vary across
environments for the same catalog, and external catalogs that can't be resolved back to an
internal one.

It is a Spark job. It calls each configured environment's admin catalog API over HTTPS, builds one
combined inventory, runs four rules against it, compares the result against the last complete run,
and writes both a human-readable report (driver logs, CSV, Markdown) and a durable history (two
Iceberg tables).

This document describes the implementation as it exists on this branch right now. Where something
is unverified, deferred, or a known limitation, it says so explicitly rather than describing
intended behavior as fact.

---

## 1. Manual Spark Application setup

This job is **not yet registered as a Marketplace application** — there is no `iom-cluster`
migration for it. Run it as a manually-configured Spark Application, using the same
configuration surface the Marketplace uses under the hood.

### Fields to set

| Field | Value | Required? |
|---|---|---|
| **Docker image** | `iomete.azurecr.io/iomete/managed-catalog-audit:<tag>` (built from `infra/Dockerfile`; use the tag being tested) | Yes |
| **Application file** | `local:///app/driver.py` | Yes — this is the file baked into the image at `/app/driver.py` (see §9) |
| **Application type** | Python | Yes |
| **Environment variables** | One entry per configured environment's token, plus optionally `APP_CONFIG_PATH` | Yes (at least one token variable; the job cannot authenticate to any environment without one) |
| **Config Map** | One entry: key `application.conf`, content = your environment list (plus the optional `reports` block, §6), mount path `/etc/configs/application.conf` | Yes — without it, `config.py` has nothing to read and the job fails immediately. It must list at least one environment; an empty list is rejected (§7). |
| **Arguments** | None required. Optionally `-v`/`--verbose` (also list unchanged ONGOING findings) and/or `--rule <key>` (repeatable, limits the terminal rule details only). See §6. | No |
| **Spark config** | None required by this job specifically. Whatever your cluster needs to reach `spark_catalog.iomete_system_db` (i.e. a working default Iceberg session catalog) must already be true of the cluster — this job does not configure its own catalog. Audited endpoints signed by a private CA need the trust settings in "HTTPS endpoints signed by a private CA" below. | Only for a private CA |
| **PVC** | None. Nothing in this job reads or writes a persistent volume. | No |
| **Schedule** | Either. `job.py` has no scheduling logic of its own — running it twice a day via a schedule versus running it manually twice produces identical behavior (see §4 for what "running it twice" actually does to history). | Your choice |

Do not add settings beyond this table merely because the UI exposes them. Nothing else in the
current implementation reads them.

### `application.conf` — what it is and how it connects to secrets

`application.conf` is HOCON. It lists environments by name and URI, and for each one names the
environment variable that holds its token — it never contains a token itself.

```hocon
environments: [
  {
    name: "east"
    uri: "https://console.east.example.com"
    token-env-var: "IOMETE_EAST_TOKEN"
  },
  {
    name: "west"
    uri: "https://console.west.example.com"
    token-env-var: "IOMETE_WEST_TOKEN"
  }
]

# Optional. Leave out to keep only the local, ephemeral report files (§6).
reports {
  output-uri = "s3a://<bucket>/<prefix>"
}
```

The `environments` array is the audit scope: every listed environment is scanned on every run.
To audit fewer environments, change the array. There is no per-run environment filter.

That file is the Config Map content, mounted at `/etc/configs/application.conf`. The token names it
references (`IOMETE_EAST_TOKEN`, `IOMETE_WEST_TOKEN`) are then set as **Spark Application Environment
Variables**, each with value `${secrets.<secret-name>}`, where `<secret-name>` is whatever you
named the actual token under IOMETE Secret Settings / Vault.

The three layers, and what lives in each:

```
application.conf (Config Map)                    — non-secret
  environments[].name           = "east"
  environments[].uri            = "https://console.east.example.com"
  environments[].token-env-var  = "IOMETE_EAST_TOKEN"     <- a reference NAME, not a value

Spark Application Environment Variables           — secret reference, not the value itself
  IOMETE_EAST_TOKEN = ${secrets.east-service-account}

IOMETE Secret Settings / Vault                     — the actual secret
  east-service-account = <the real service-account token, entered once, never seen again>
```

At runtime, the platform resolves `${secrets.east-service-account}` into the real token and sets it as
the `IOMETE_EAST_TOKEN` environment variable in the driver process. `config.py` reads
`os.environ["IOMETE_EAST_TOKEN"]` — it never sees `application.conf`'s `token-env-var` value as
anything other than a name to look up.

**Never put a token, or a `${secrets...}` reference, directly into `application.conf`.** It only
ever contains non-secret metadata: environment names, URIs, and the *names* of environment
variables.

### Adding another environment later

1. Add an entry to the `environments` list in `application.conf` (Config Map content) with a new
   `name`, `uri`, and a `token-env-var` name you choose (convention: `IOMETE_<NAME>_TOKEN`, but
   nothing enforces this — it's whatever string you put on both sides).
2. Add a Spark Application environment variable with that same name, value `${secrets.<name>}`.
3. Create that secret under IOMETE Secret Settings / Vault if it doesn't already exist, holding a
   valid admin-scoped access token for that environment (it calls
   `GET /api/v1/admin/spark/settings/catalogs`, which requires admin permission).
4. No code change, no image rebuild.

### HTTPS endpoints signed by a private CA

The job calls each environment's `uri` with Python's standard library (`urllib`), which checks
certificates against OpenSSL's default trust store. That store holds public certificate
authorities only. If an audited endpoint's certificate is issued by a private enterprise CA, that
environment fails with `CERTIFICATE_VERIFY_FAILED ... unable to get local issuer certificate`
during the TLS handshake, before any token is sent.

A Java truststore that the platform mounts for Spark does not help here. Python does not read JKS
truststores or the `javax.net.ssl.*` JVM settings.

The fix is configuration, not code:

1. Make a PEM bundle with the CA chain (root plus any intermediate certificates not sent by the
   servers) available inside the driver pod, using the platform's supported mechanisms. For
   example, Spark's driver secret mount, set in the Spark Application's Spark config:
   `spark.kubernetes.driver.secrets.<secret-name>=<mount-directory>`.
2. Point `SSL_CERT_FILE` at the bundle for the driver, for example
   `spark.kubernetes.driverEnv.SSL_CERT_FILE=<mount-directory>/<bundle>.crt`. On platform
   versions where the data plane's `javaTrustStore.caCertFileName` is supported and set, the
   platform sets `SSL_CERT_FILE` in Spark pods itself.
3. Confirm with a TLS handshake against each endpoint before relying on a full run.

`SSL_CERT_FILE` replaces OpenSSL's default CA file, but the system CA directory is still consulted.
Never disable certificate verification: these requests carry service-account tokens.

### If a required field is missing

`config.py.load_environments()` raises `ValueError` immediately, before any environment is
contacted, if `environments` is empty or a referenced `token-env-var` has no value set. The message
names the environment and the variable name — never a value. See §8.

---

## 2. Architecture and execution flow

```
Spark Application configuration
(application.conf Config Map + secret-backed environment variables)
        |
        v
  driver.py                    spark-submit entrypoint; builds nothing itself
        |
        v
  job.py : main()               orchestrates the whole run
        |
        v
  fetch_current_inventory()     the inventory-acquisition seam (config.py + inventory.py)
        |
        v
  one HTTPS call per configured environment
  (GET /api/v1/admin/spark/settings/catalogs, Bearer token)
        |
        v
  normalized inventory           one polars DataFrame, all environments combined
        |
        v
  MC001 / MC002 / MC003 / MC004  (rules.py, pure functions over the DataFrame)
        |
        v
  compare against last COMPLETE run  (history.py)
        |
        v
  NEW / ONGOING / RESOLVED / UNVERIFIED
        |
        v
  Iceberg tables (persistence.py / spark_persistence.py)
        |
        v
  reporting.py: driver log report, local CSV/Markdown, optional durable copy
```

### Module responsibilities

| File | Responsibility | Notes |
|---|---|---|
| `driver.py` | `spark-submit` entrypoint. | Three lines: imports `job.main` and calls it. Nothing else. |
| `job.py` | Orchestrates one full run: fetch, run rules, diff against history, persist, report. | The only place that imports `pyspark`, and only inside a function (`create_spark_persistence`), so `python job.py --help` and every unit test run without PySpark installed. |
| `config.py` | Reads `application.conf`, resolves each environment's token from its named environment variable. | Owns the `Environment` dataclass. Raises loudly on a missing token — never falls back silently. |
| `inventory.py` | Calls each environment's admin catalog API, flattens the JSON into a `polars.DataFrame`, isolates per-environment failures so one bad environment doesn't stop the others. | `fetch_current_inventory()` is the seam described below. `fetch_catalog_inventory()` is the lower-level, environment-list-driven fetch it wraps. |
| `models.py` | Shared dataclasses: `Environment`-adjacent `ScanFailure`, `InventoryResult`, `Finding`, `RuleResult`, `Severity`. | No logic beyond two small derived properties. |
| `rules.py` | MC001–MC004. Each rule returns a `RuleResult`: its findings, how many catalogs or locations it checked, and any notes. `run_rules()` always returns all four. | Knows nothing about HTTP, tokens, or where the DataFrame came from — only about its column names (`env_name`, `catalogType_classification`, `properties_uri`, `lakehouseDir`, `credentials_endpoint`, `credentials_accessKey`, etc.). |
| `redaction.py` | Strips userinfo, query strings and fragments from URIs; turns credential values into `set` / `empty` / `masked`. | Used by the rules (evidence text) and by every report output. |
| `history.py` | Fingerprints findings, compares current vs. previous, assigns NEW / ONGOING / RESOLVED / UNVERIFIED. | Has no persistence or reporting code — pure comparison logic. |
| `persistence.py` | Defines `AuditRunRecord` / `AuditFindingRecord` and builds them from a run's results. | No Spark code — this is deliberately Spark-agnostic so it's testable without a Spark session. |
| `spark_persistence.py` | The only module that talks to Spark. Creates the two tables if missing, reads the previous complete run, appends run/finding rows, writes the optional durable report copy through the driver's Hadoop FileSystem, and quiets Iceberg's metrics logger. | Takes `spark: Any`, not a typed PySpark object, so this file and its tests never import `pyspark` either. |
| `reporting.py` | Terminal report, CSV and Markdown content, and the rule metadata (names, explanations) used by all of them. | The only place that renders `ScanFailure` into human text (including the 401 guidance — see §7). |
| `infra/Dockerfile`, `infra/requirements.txt` | Image build. | See §9. |
| `conf/application.conf` | Local example config, for reference and local `python job.py` runs against a manually-set `APP_CONFIG_PATH`. | Not baked into the image — the real config always comes from the Spark Application's Config Map at deploy time. |

### Why `fetch_current_inventory()` exists

`inventory.py` has two functions: `fetch_catalog_inventory(environments)`, which does the actual
HTTP work given an already-loaded environment list, and `fetch_current_inventory()`, which just
calls `load_environments()` and then `fetch_catalog_inventory()`.

`job.py` calls only `fetch_current_inventory()`. Nothing downstream of that call —
`rules.py`, `history.py`, `persistence.py`, `spark_persistence.py`, `reporting.py` — imports
`config.py` or knows how the `InventoryResult` it receives was produced. They depend only on the
`InventoryResult` shape.

This means today's inventory source (one config file, one HTTP call per environment) could be
replaced by a different function with the same `() -> InventoryResult` signature — e.g. one backed
by a different discovery mechanism — by changing what `fetch_current_inventory()` does internally,
or swapping the one call site in `job.py`, without touching any rule, any history logic, or the
persistence schema. **No such alternative source exists today, and none is planned as part of this
implementation** — this describes a structural property of the current code, not a roadmap.

---

## 3. MC001 – MC004

All four rules take the full normalized inventory (`polars.DataFrame`) and return a `RuleResult`
(findings, a count of what was checked, notes). All four always run on every execution; `--rule`
only changes what the terminal shows. None of them mutate the inventory or call out to anything
external. `spark_catalog` is excluded from every rule as a system catalog. If no catalogs were
collected at all, every rule is reported as "not evaluated" rather than "0 findings".

### MC001 — Catalog managed by more than one environment

- **Severity:** HIGH
- **Config key:** `catalog-ownership`
- **Input fields:** `name`, `catalogType_classification`, `env_name`
- **Logic:** filters to catalogs where `catalogType_classification == "internal"`, groups by catalog
  `name`, flags any group with more than one distinct `env_name`.
- **Trigger:** the same catalog name is configured as **internal** on two or more environments.
- **Example:** environments `east` and `west` both have a catalog named `finance` with
  `catalogType.classification = internal` → one MC001 finding, `managers = (east, west)`.
- **Evidence:** each managing environment with its `lakehouseDir`, and whether the locations are
  the same (both environments manage the same data) or different (possibly two separate catalogs
  that share a name). Trailing slashes are ignored when comparing.
- **What a finding means:** more than one environment claims to be the authoritative manager of that
  catalog name. Ownership is ambiguous.
- **What it does not necessarily mean:** it is not evidence of data corruption or an active
  incident — it's a configuration ambiguity that should be resolved by picking one authoritative
  manager and reconfiguring the others to consume it externally.
- **Investigation:** confirm which environment should own the catalog; reconfigure the others as
  external, pointing at the owner's `/catalogs/<name>` endpoint.

### MC002 — Internal catalog URI does not match the catalog

- **Severity:** HIGH
- **Config key:** `internal-uri-consistency`
- **Input fields:** `name`, `catalogType_type`, `catalogType_subtype`, `catalogType_classification`,
  `properties_uri`, `env_name`
- **Logic:** filters to `classification == "internal"` AND `type == "iceberg"` AND
  `subtype == "rest"`. For each candidate, parses `properties_uri` and requires: a valid HTTP(S)
  URI; a path ending in `/internal/catalogs/<catalog-name>`; and that `<catalog-name>` matches the
  catalog's own configured `name`.
- **Trigger:** any one of those checks fails — missing URI, malformed URI, wrong path shape, or a
  catalog-name mismatch between the configuration and the URI itself.
- **Example:** catalog `finance` on environment `east` has
  `properties_uri = https://cp.example/internal/catalogs/finances` (typo) → MC002 finding: "Catalog
  name mismatch: configuration name is 'finance' but properties_uri points to 'finances'."
- **What a finding means:** the internal catalog's advertised endpoint doesn't structurally agree
  with its own name — something that would prevent it from being resolved correctly, including by
  MC004 on a consuming environment.
- **What it does not necessarily mean:** it says nothing about whether the catalog's actual data is
  affected — only that its self-description is inconsistent.
- **Note on what this rule deliberately does not check:** an earlier version of the storage-topology
  concept in this codebase grouped internal catalogs by shared `lakehouseDir` and flagged any bucket
  used by more than one environment. That was removed: real environment data showed multiple
  legitimate catalogs sharing one base bucket is normal, not a conflict. MC002 as it exists now
  checks URI self-consistency only, never shared storage.

### MC003 — Same storage location reached with different keys (recommendation)

- **Severity:** RECOMMENDATION (not HIGH — this configuration is supported)
- **Config key:** `storage-credential-variation`
- **Input fields:** `name`, `lakehouseDir`, `credentials_endpoint`, `credentials_accessKey`,
  `env_name`, and the catalog properties that can set credentials (below)
- **Logic:** considers rows with a non-null `name` and `lakehouseDir`. Rows whose credential cannot
  be compared are set aside (see "When credentials cannot be compared"). Groups by catalog `name`
  and `lakehouseDir` with trailing slashes removed, which is exactly the pair that forms the MC003
  fingerprint. Inside a group, environments are compared per endpoint (also ignoring a trailing
  slash): if more than one environment uses the same endpoint *and* more than one distinct access
  key is present, that is variation. Variation found under several endpoints of one location is reported as a single
  finding, so one location can never produce two findings with the same fingerprint.
- **Trigger:** the same catalog and storage location is configured with more than one distinct
  object-storage access key across environments.
- **Example (rule logic, from the test suite):** environment `east` configures catalog `finance` with
  access key `KEY_A`; environment `west` configures the same catalog/storage/endpoint with `KEY_B` →
  one MC003 finding, evidence `Endpoint: <endpoint>`, `Key A: east`, `Key B: west`. Key values
  are **never** shown. An empty key is shown as `No access key: <environments>`.
- **What a finding means:** operationally, that credential rotation/management is more complex than
  necessary for this catalog, since two different keys are in play for the same target.
- **What it does not necessarily mean:** a security problem or a misconfiguration — the docstring
  and the finding's own `impact` text are explicit that this is supported and not a failure.

#### When credentials cannot be compared

MC003 compares an environment only when its catalog list gives a usable access key for that
catalog. What the list returns depends on the environment being audited, not on the environment
running this Spark Application, and the job decides from the returned values alone. It does not
compare an environment at a location when:

| Reason shown | What the catalog list returned for that catalog |
|---|---|
| `masked by the catalog API` | The access key or the endpoint as `********`. Some releases mask these values. |
| `no access key on the catalog` | No access key. The credential in use is not visible in the catalog list. |
| `no endpoint on the catalog` | An access key but no endpoint. Keys are only compared under the same endpoint, and a missing endpoint may resolve differently in each environment. |
| `a catalog property may change the effective credential` | One of the catalog properties `s3.access-key-id`, `client.credentials-provider` or `header.X-Iceberg-Access-Delegation`, in any letter case. The audit cannot tell which credential is in effect, so it does not use the listed access key. |

In every case the effective credential identity is unavailable to the audit, and the environment
counts as neither matching nor different. Only storage locations shared by two
or more environments matter, and a catalog without a storage location is skipped. Then:

- The other environments at that location are still compared. A finding names the skipped ones as
  `Not compared: <environment> (<reason>)`, the rules table shows `N (partial)`, and the rule's
  notes give the counts and the environments for each reason.
- If no shared location has two environments that can be compared, MC003 is reported as **not
  evaluated** ("insufficient credential identity"), never as "0 findings".
- An earlier MC003 finding at a location where an environment could not be compared stays
  **UNVERIFIED**, never RESOLVED (§4).

The access key values are only compared in memory; they never reach a finding, a log line or a
report file (the inventory export replaces them with `set` / `empty` / `masked`, §8).

### MC004 — External catalog target cannot be resolved

- **Severity:** HIGH
- **Config key:** `external-target-resolution`
- **Input fields:** `name`, `lakehouseDir`, `catalogType_type`, `catalogType_subtype`,
  `catalogType_classification`, `properties_uri`, `env_name`
- **Logic:** takes every external Iceberg REST catalog (`classification == "external"`,
  `type == "iceberg"`, `subtype == "rest"`) and tries to resolve it against the full scanned
  inventory's internal Iceberg REST catalogs. Resolution has two steps:
  1. Parse the target catalog name out of `properties_uri` — the last path segment after
     `/catalogs/`.
  2. Among internal catalogs with that exact name, require at least one whose `lakehouseDir`
     matches (after normalization — see below).
- **Trigger:** either step fails — the URI can't be parsed into a target name, no internal catalog
  with that name exists anywhere in the scan, or one does exist but none of them share the external
  catalog's storage location.
- **Example** (from the rule's own docstring): environment `east` has an external catalog named
  `finance_alias` with `properties_uri = https://cp.example/catalogs/finance` and
  `lakehouseDir = s3://finance-bucket/`. Environment `west` has an internal catalog named `finance`
  with `lakehouseDir = s3://finance-bucket/`. **This resolves — no finding** — even though the local
  alias name (`finance_alias`) differs from the target name (`finance`). Only the URI-derived target
  name and the storage location have to agree; the external catalog's own local name is irrelevant
  to resolution.
- **Evidence:** the target catalog name, the target host from `properties_uri` and whether that host
  belongs to a configured environment (matched against each environment's `uri` host), the external
  catalog's storage, and for each same-named internal candidate its environment and storage. URIs are
  shown without userinfo or query strings.
- **What a finding means:** an external catalog reference in the scanned topology doesn't point at
  anything this audit could find internally — it may be stale, pointed at an environment outside the
  scan, or misconfigured.
- **What it does not necessarily mean:** it does not mean the external catalog is nonfunctional —
  only that this audit, working from the environments it was given, could not verify it. An
  environment legitimately outside the configured scan would also produce this finding.
- **Storage normalization:** both `properties_uri`-derived paths and `lakehouseDir` values are
  normalized before comparison — trailing slashes are stripped (`s3://bucket` and `s3://bucket/`
  are treated as identical), and URL-encoded path segments are decoded. This was added after real
  environment data showed both forms in use for otherwise-identical storage locations.
- **Deliberately out of scope for MC004:** JDBC catalogs, non-Iceberg catalogs, and the
  multiple-internal-managers case (that's MC001's job, not MC004's).

---

## 4. Scan completeness and finding lifecycle

### COMPLETE vs. PARTIAL

`InventoryResult.status` is `"COMPLETE"` if every configured environment was reached successfully,
`"PARTIAL"` if one or more failed. One environment's failure (network error, auth failure, malformed
response, anything) never stops the others — `fetch_catalog_inventory` catches exceptions
per-environment inside its loop, so the remaining environments are still attempted.

This status is a run-level summary. It does not, by itself, decide whether an old finding can be
marked RESOLVED — that's decided per finding, using the scope described below.

### Finding fingerprints

Each finding gets a stable SHA-256 fingerprint computed from a rule-specific subset of its fields —
deliberately excluding `title`, `details`, `evidence`, `impact`, and `recommendation`, so that
improving the wording of a finding does not make it look like a new problem. What contributes to
each rule's identity (`history.py:_identity_for_finding`):

| Rule | Identity fields |
|---|---|
| MC001 | `rule_id`, `catalog` |
| MC002 | `rule_id`, `catalog`, sorted `managers` |
| MC003 | `rule_id`, `catalog`, normalized `storage` |
| MC004 | `rule_id`, `catalog`, normalized `storage`, sorted `consumers` |

### NEW / ONGOING / RESOLVED / UNVERIFIED

A finding present in the current run and previously present → **ONGOING**. Present now, not
previously → **NEW**.

Previously present, absent now, is where a single COMPLETE/PARTIAL flag isn't precise enough.
Every finding carries the environments that produced it, in `managers` and/or `consumers` (see the
identity table above — those fields aren't part of every rule's identity, but they're always
populated). `compare_findings` only marks an absent finding **RESOLVED** when *every one* of those
environments was successfully scanned in the current run: the exact scope needed to re-evaluate
that specific finding was actually re-observed, and the problem is genuinely gone. If any of those
environments failed this run, or is no longer even listed in `application.conf`, the finding is
marked **UNVERIFIED** instead — its absence isn't evidence of anything, because the part of the
world it depended on wasn't looked at this run.

```
Run 1 → finding exists                                            → NEW
Run 2 → same finding exists                                       → ONGOING
Run 3 → finding absent, its full scope was successfully rescanned → RESOLVED
Run 3 → finding absent, part of its scope failed or was removed   → UNVERIFIED
```

A scanned environment can still be impossible to evaluate for one rule. For MC003, an environment
whose credential could not be compared at a finding's location (§3) also keeps that finding
UNVERIFIED, with the reason `<environment> could not be compared (<reason>)`. Once the environment
returns a comparable access key again, the finding becomes ONGOING or RESOLVED as usual.

UNVERIFIED findings are re-inserted into `managed_catalog_audit_findings` on every run, the same
way ONGOING findings are, for as long as their scope stays unreachable. This is deliberate: the
alternative — not re-asserting them — would make them invisible to `load_previous_complete_run`'s
next comparison, and they'd be forgotten rather than carried forward.

**Known consequence — permanently decommissioned environments:** if an environment is removed from
`application.conf` for good, every finding that depended on it stays UNVERIFIED forever, re-inserted
on every run, since nothing in this job acknowledges or archives a finding. That's intentional — an
honest "can't confirm this" that never clears is preferable to a false RESOLVED. There's no CLI flag
or config knob to prune these; doing so is a manual database operation, and building an
acknowledgement workflow is out of scope for this job (§10).

**Reduced-scope runs are not a fleet-wide baseline.** A manual smoke test against one or two
environments instead of the full configured fleet will correctly leave every finding outside that
subset as UNVERIFIED rather than RESOLVED — but running scans like that routinely, instead of the
full configured fleet, will pile up UNVERIFIED rows for everything outside whatever was scanned.
Treat a reduced-scope run as a one-off check, not as a substitute for a real full-fleet scheduled
run.

---

## 5. Persistence

Two Iceberg tables, both under `spark_catalog.iomete_system_db`:

- `managed_catalog_audit_runs`
- `managed_catalog_audit_findings`

### Why two tables

A run needs exactly one row even when it found nothing (a clean COMPLETE run with zero findings is
still a real, recordable execution). Findings need a variable number of rows per run, including
zero. Two tables is the natural shape for that; collapsing them would need a nullable
sentinel-for-"no findings" row, which is worse.

### `managed_catalog_audit_runs` — one row per execution

```sql
CREATE TABLE IF NOT EXISTS spark_catalog.iomete_system_db.managed_catalog_audit_runs (
    run_id STRING,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    scan_status STRING,                      -- 'COMPLETE' or 'PARTIAL'
    configured_environment_count BIGINT,
    successful_environment_count BIGINT,
    failed_environment_count BIGINT,
    catalog_count BIGINT,
    high_count BIGINT,
    warning_count BIGINT,
    recommendation_count BIGINT,
    total_finding_count BIGINT,
    failed_environments ARRAY<STRING>
)
USING iceberg
PARTITIONED BY (days(completed_at))
```

`failed_environments` is just names (`tuple(failure.environment for failure in result.failures)` in
`job.py`) — the failure *reason*, the 401 guidance text, and the credential-reference name are never
persisted here. They exist only in the driver logs / CSV / Markdown for that run (see §6).

### `managed_catalog_audit_findings` — variable rows per run

```sql
CREATE TABLE IF NOT EXISTS spark_catalog.iomete_system_db.managed_catalog_audit_findings (
    run_id STRING,
    finding_fingerprint STRING,
    finding_status STRING,                   -- 'NEW' / 'ONGOING' / 'RESOLVED' / 'UNVERIFIED'
    rule_id STRING,
    severity STRING,
    title STRING,
    catalog STRING,
    storage STRING,
    managers ARRAY<STRING>,
    consumers ARRAY<STRING>,
    evidence ARRAY<STRING>,
    details STRING,
    impact STRING,
    recommendation STRING,
    observed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(observed_at))
```

### Append behavior, ordering, and why it matters

Both tables are append-only (`INSERT`, no `MERGE`/`UPDATE`) — this is a snapshot-per-run history,
not a mutable current-state table. `save_findings()` issues one multi-row `INSERT ... VALUES (...),
(...), ...` for the whole run rather than one insert per finding.

**`job.py` writes findings first, the run row last, deliberately** (the comment in `job.py` states
this explicitly): the run row is the completion marker. `load_previous_complete_run()` only ever
looks at `managed_catalog_audit_runs` filtered to `scan_status = 'COMPLETE'`. If `save_findings`
succeeds but the process dies before `save_run` runs, there is no COMPLETE run row recorded for that
execution — a future run's "previous complete run" lookup skips straight past it, and a future
COMPLETE run's RESOLVED-detection is never fooled by an execution that didn't finish. The orphaned
finding rows (written, but never claimed by a run row) are harmless — nothing ever queries findings
except by an already-known `run_id`.

### First-run vs. subsequent-run behavior

First run ever: `load_previous_complete_run()` returns `None` (empty table) → `previous_findings =
[]` → every finding computed this run is **NEW**. Every subsequent run: the newest COMPLETE run's
findings are loaded and used as the comparison baseline for NEW/ONGOING/RESOLVED/UNVERIFIED, per §4.

### If persistence fails

Neither `save_findings` nor `save_run` is wrapped in `try/except` in `job.py` — an exception (table
creation failure, a Spark SQL error, cluster unavailability) propagates uncaught, and the process
exits non-zero. This is deliberate, not an oversight: a persistence failure must never be presented
as a successful audit, and letting the exception surface (rather than swallowing it) is what
guarantees that.

---

## 6. Output behavior — where do I actually see the result?

### Driver log report

Every run prints one report to the driver log, in this order:

1. **Run, scan and findings summary.** Run ID, completion time, the previous complete run used as the
   baseline, scan status (`COMPLETE` / `PARTIAL`), environment and catalog counts, and current
   findings by severity. Failed environments are listed with their reason.
2. **Changes since the previous complete run.** NEW, RESOLVED and UNVERIFIED counts, then one line
   for the rest: "N ongoing findings are unchanged", or, on the first run, "every current finding is
   NEW".
3. **Rules table.** All four rules, always, with their current finding count, `0`, `N (partial)`
   when some environments could not be evaluated for that rule, or `not evaluated`. A rule is never
   left out.
4. **One section per rule.** Severity, what the rule checks, why it matters, the recommended action,
   how many catalogs or locations it checked, its result, and any note. Then its findings, grouped by
   lifecycle status, each with the rule's evidence (§3) and the reason it was classified that way.
   The rule explanation is printed once per rule, not per finding.
5. **Report files and audit history.** Where this run's files went (next subsections) and the two
   Iceberg tables.

What the rule sections list:

| Status | Default | `-v` / `--verbose` |
|---|---|---|
| NEW | listed with evidence | listed with evidence |
| RESOLVED | listed with evidence | listed with evidence |
| UNVERIFIED | listed, with which environment could not be re-checked and why (failed this run, no longer configured, or, for MC003, could not be compared) | same |
| ONGOING | one line per rule: "N unchanged findings. Run with -v/--verbose to list them." | listed with evidence |

Each list is capped at 100 entries per rule and status, followed by `- ... truncated N additional
finding(s)`.

This follows the convention of the Cleanup Untracked Table Folders job, which has no verbose switch:
it always prints its full report and caps each list at 100 entries with a truncation line. This job
does the same for everything that changed. The one difference is ONGOING findings: they repeat
unchanged on every scheduled run, so they are summarised by default, and the existing `-v` /
`--verbose` flag lists them. The CSV and Markdown files always contain every finding.

`--rule <key>` limits the **rule sections** in the driver log to the given rules. It does not
change which rules run, what is persisted, the lifecycle, the summary, the rules table, or the CSV
and Markdown files, which always cover all four rules.

### Report files: local and ephemeral by default

Every run writes three files to the driver's working directory (`/app` in the image):

| Local file | Contents |
|---|---|
| `managed_catalog_findings.csv` | Every finding of this run with its `lifecycle_status` (NEW, ONGOING, RESOLVED, UNVERIFIED) and `finding_fingerprint`. |
| `managed_catalog_inventory.csv` | The combined catalog inventory, sanitized (§8). |
| `managed_catalog_audit.md` | The same report as the driver log, complete: all rules, all statuses, ONGOING included. |

**These files are removed with the driver pod.** The report says so next to their paths. They are
useful while the pod exists; they are not a record.

### Optional durable copy

Add this to `application.conf` to keep a copy of the three files:

```hocon
reports {
  output-uri = "s3a://<bucket>/<prefix>"
}
```

Each run then also writes:

```
<output-uri>/<yyyy-mm-dd>/<run-id>/findings.csv
<output-uri>/<yyyy-mm-dd>/<run-id>/inventory.csv
<output-uri>/<yyyy-mm-dd>/<run-id>/report.md
```

The date is the run's completion date in UTC. The copy is written through the Spark driver's own
Hadoop FileSystem configuration, the same one Spark uses for its event logs, so it needs no extra
credentials and no custom storage client. The bucket must be one that configuration can write to.
The durable inventory is sanitized exactly like the local one; the files are byte-for-byte the same.

If `output-uri` is set and the copy fails, the audit history is already saved, the report shows the
failure, and the job exits non-zero so the missing copy is not overlooked (§7). If `output-uri` is
not set, the job works exactly as before and says the durable copy is not configured.

### Durable result: the two Iceberg tables

`managed_catalog_audit_runs` and `managed_catalog_audit_findings` (§5) are the audit history and the
only output guaranteed to outlive the driver pod regardless of configuration.

---

## 7. Failures and troubleshooting

| Symptom | What actually happened | What to do |
|---|---|---|
| Job exits immediately with `ValueError: Environment '<name>' references token-env-var '<VAR>', which is not set` | `application.conf` names a `token-env-var` that has no environment variable set (or the Marketplace `envVars` entry never resolved its `${secrets...}` reference) | Confirm the Spark Application has an environment variable named exactly `<VAR>`, with value `${secrets.<name>}`, and that `<name>` exists in Secret Settings/Vault |
| Job exits immediately with `ValueError: No environments configured` | `application.conf`'s `environments` list is empty (or missing) | Add at least one environment to the Config Map. An audit with nothing configured is a configuration mistake, not a valid empty run. |
| One environment shows `Authentication failure - verify or rotate the credential referenced by '<VAR>'` in "Failed environments" | That environment returned HTTP 401 | The job does **not** claim the credential is "expired" — only that authentication failed. Verify the token stored under the referenced secret is correct, and rotate it if you suspect it's stale. `<VAR>` names the environment variable, never the token value. |
| One environment fails with a plain `HTTPError`/403 message, no credential guidance | HTTP 403 (or any non-401 HTTP status) | **Not treated as a credential problem.** A 403 usually means the token authenticated fine but lacks admin permission on that environment — check the token's role/permissions, not its validity. |
| One environment fails with `CERTIFICATE_VERIFY_FAILED ... unable to get local issuer certificate` | The endpoint's certificate chains to a CA the driver's Python/OpenSSL does not trust, usually a private enterprise CA | Not a token problem: the handshake fails before the token is sent. Give the driver the CA bundle and set `SSL_CERT_FILE` (§1, "HTTPS endpoints signed by a private CA"). Never disable verification. |
| One environment fails with `URLError`, other `SSLError`, timeout, or similar | Network/TLS/connectivity issue reaching that environment, not authentication | Reported with its real exception type and message. Treat as a network/connectivity problem, not a credential one. |
| One environment fails, run still completes normally (exit 0) | Working as designed — per-environment failure isolation (§4). At least one other environment succeeded. | Check `scan_status` — it will be `PARTIAL`. Other environments' results are still valid. |
| Job runs to completion, prints its full report, then exits **non-zero** with `FATAL: 0 of N configured environments were successfully scanned this run` | Every configured environment failed this run — not a partial gap, total failure | The run's diagnostics and an Iceberg run row (`scan_status = 'PARTIAL'`, `successful_environment_count = 0`) are still written before the process exits, so history isn't lost. The non-zero exit is what makes the Spark Application report FAILED instead of a false SUCCEEDED. Treat this as the whole audit not having run this time — fix whatever made every environment fail (usually credentials or network) and rerun. |
| `application.conf` is missing, unreadable, or malformed HOCON | Config Map not attached, wrong mount path, or invalid syntax | `pyhocon.ConfigFactory.parse_file` raises; check the Config Map is present and mounted exactly at `/etc/configs/application.conf` (or that `APP_CONFIG_PATH` points at wherever it actually is) |
| Job fails before printing anything, with an import error | A runtime dependency is missing from the image, or PySpark isn't available where expected | See §9 — this should not happen if the image was built from `infra/Dockerfile` against a working `spark-py` base, but it is the first thing to check on a fresh RC image |
| Report shows `Durable copies - FAILED writing under ...` and the job exits non-zero after an `ERROR: reports.output-uri is configured ...` line | The durable report copy could not be written (wrong bucket, no write access through the driver's Hadoop configuration, bad URI) | The audit and its history completed; only the copy failed. Fix `reports.output-uri` or storage access, or remove the `reports` block. |
| Spark `RpcEndpointNotFoundException` during BlockManager re-registration, or audit-logging errors at shutdown, after the report and history were written | Spark or platform runtime messages, not produced by this job | If the report printed and the run row exists in `managed_catalog_audit_runs`, the audit completed. Raise persistent occurrences with the platform team. |
| MC003 shows `not evaluated` (insufficient credential identity) or `N (partial)` | For some audited environments the catalog list does not show a usable credential identity: a masked value, no access key or endpoint, or a catalog property that may change the credential (§3) | Expected when the catalog list does not expose comparable access keys. Nothing to fix in this job; the rule's notes list each environment and reason. |
| `spark.sql(...)` fails during `ensure_tables()`/`save_run()`/`save_findings()` | The Spark session doesn't have a working default Iceberg session catalog, or the cluster can't reach the metastore/object storage backing `spark_catalog.iomete_system_db` | This is a cluster-level Iceberg/catalog problem, not something this job can work around — confirm the cluster's default catalog works for a plain `CREATE TABLE ... USING iceberg` outside this job first |

**Never printed, never persisted, anywhere in this job:** the resolved token value, the
`Authorization` header, any object-storage access key or secret key, or any other credential value
returned by the catalog API. `credentials_accessKey` is only compared in memory for MC003 (§3).

---

## 8. Security model

- Real credentials (per-environment service-account tokens) live only in IOMETE Secret
  Settings/Vault.
- The Spark Application's own Environment Variables carry `${secrets.<name>}` *references*, which
  the platform resolves into the driver's actual environment at deploy time — the job process only
  ever sees the resolved value in `os.environ`, never the reference syntax.
- `application.conf` (the Config Map) contains only non-secret configuration: environment names,
  URIs, and the *names* of environment variables. It is safe to view, log, or check into version
  control as-is.
- `token-env-var` values like `IOMETE_EAST_TOKEN` are operational metadata — a pointer to where a
  credential lives — not the credential itself. They appear in error messages and reports (e.g. the
  401 guidance in §7) by design, so an operator knows which secret to check.
- Resolved token values are never logged, never written to a report, never persisted to either
  Iceberg table.
- The catalog API can return access keys and storage endpoints in clear text, depending on the
  audited environment (§3). The job therefore treats every credential field as
  sensitive:
  - `credentials_accessKey` (used only by MC003) is compared for equality in memory. Evidence names
    groups of environments (`Key A: ...`, `Key B: ...`), never a key.
  - The inventory CSV, local and durable, replaces every column whose name contains `password`,
    `token`, `secret` or `key` with a `<column>_state` column holding `set`, `empty` or `masked`.
  - Userinfo (`user:password@`), query strings and fragments are removed from every URI shown in
    the terminal, the Markdown, the CSV files and finding evidence.
- Tests feed real-looking access keys, secret keys, property tokens and URI passwords through the
  rules and every output, and assert none of them appear.

All example values in this document (`east`, `west`, `console.east.example.com`,
`IOMETE_EAST_TOKEN`, `east-service-account`) are fictional/generic placeholders, not real customer
values.

---

## 9. Development and maintenance

### Tests

```bash
python -m unittest discover -s test -v
```

Layout: `test/test_config.py`, `test/test_inventory.py`, `test/test_rules.py`, `test/test_history.py`,
`test/test_persistence.py`, `test/test_spark_persistence.py`, `test/test_reporting.py`,
`test/test_redaction.py`, `test/test_job.py`. `models.py` has no dedicated test file — it's plain
dataclasses, exercised indirectly through the others. None of the tests require PySpark —
`spark_persistence.py`'s tests use hand-written fakes (`FakeSpark` capturing issued SQL strings, and a
fake JVM for the Hadoop FileSystem write and the logger level) rather than a real session.

### Image layout

```
managed-catalog-audit-job/
  driver.py, job.py, config.py, inventory.py, models.py, rules.py, history.py,
  persistence.py, spark_persistence.py, redaction.py, reporting.py   <- copied flat into /app
  infra/
    Dockerfile
    requirements.txt
  conf/
    application.conf          <- local example only, NOT copied into the image
  test/                        <- excluded from the build context by .dockerignore
```

Build (do not push without checking with whoever owns Harbor access):

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -f infra/Dockerfile -t iomete.azurecr.io/iomete/managed-catalog-audit:<tag> . \
  --sbom=true --provenance=true
```

or `make -C managed-catalog-audit-job docker-push` (which does the same thing, and does push —
confirm the tag first).

- `infra/Dockerfile` — base image `iomete.azurecr.io/iomete/spark-py:3.5.5-v6` (same tag
  `data-compaction-job` uses); copies `infra/requirements.txt`, `pip install`s it, then copies the
  eleven flat `.py` files (including `driver.py`) to `/app/`. A new module must be added to the
  Dockerfile's `COPY` line. `local:///app/driver.py` in the Spark
  Application's application-file field refers to this exact path.
- `infra/requirements.txt` — `polars==1.43.2`, `pyhocon~=0.3.63`. Nothing else; PySpark is assumed
  present in the base image and is never installed here.
- `APP_CONFIG_PATH` — optional environment variable overriding where `config.py` looks for the
  config file. Defaults to `/etc/configs/application.conf` if unset. Useful for local runs outside a
  Spark Application (`APP_CONFIG_PATH=./conf/application.conf python job.py`).

### Logging

Iceberg logs a full metrics report at INFO for every table scan and commit, which buries the audit
report in the driver log. `create_spark_persistence()` sets only the
`org.apache.iceberg.metrics.LoggingMetricsReporter` logger to WARN, for this application. Its
warnings and errors still appear, and every other Spark and Iceberg logger is unchanged.

### Where do I change X?

| I need to... | Change |
|---|---|
| Change how environments/credentials are discovered or configured | `config.py` |
| Change how inventory is fetched from environments | `inventory.py` |
| Add, remove, or modify a rule | `rules.py` + its tests in `test/test_rules.py` |
| Change what makes two findings "the same" across runs, or the NEW/ONGOING/RESOLVED/UNVERIFIED logic | `history.py` |
| Change the persisted schema or how runs/findings are read/written | `persistence.py` (shapes) and/or `spark_persistence.py` (the actual Spark SQL) |
| Change terminal, CSV, or Markdown output | `reporting.py` (and `redaction.py` for what is masked) |
| Change the packaged image | `infra/Dockerfile`, `infra/requirements.txt` |
| Change the entrypoint | `driver.py` |

Verify this table against the code before relying on it for anything non-trivial — it's a starting
point, not a guarantee that a change stays contained to one file.

---

## 10. Deferred / explicitly out of scope for this RC

Not implemented, not planned as part of this change:

- Email delivery of a completion report.
- A scheduler-specific code path (scheduling is a Spark Application concern, external to this job).
- A UI/dashboard beyond the driver logs and the Iceberg tables.
- An acknowledgement/resolution workflow for findings.
- Automatic remediation of anything this job detects.
- Official Marketplace registration (an `iom-cluster` migration/template) — see §1.
- PVC-backed report storage. The optional object-storage copy (§6) covers durable report files.
- MC003 for environments whose catalog list masks or omits access keys (§3). It needs a safe,
  non-reversible distinguishing signal from the API; no such signal exists today.
- Selecting a subset of the configured environments per run. The `environments` array is the scope.
- New rules beyond MC001–MC004.
- Quieting Spark's own INFO logging. Only Iceberg's metrics reporter logger is set to WARN (§9).
- Any multi-cluster/centralized-inventory architecture beyond the `fetch_current_inventory()` seam
  described in §2, which is a structural property of the current code, not a built feature.
