#!/usr/bin/env python3
"""Find a Spark config setting on every compute of every listed IOMETE cluster and record it in Iceberg.

Which setting is up to whoever deploys the job: SCAN_KEY names the config key and SCAN_VALUE the value,
both as patterns. It is for settings that should not be on a compute, or not for long. The case it was
written for: a compute left at spark.log.level=DEBUG, whose driver log then holds far more than anyone
meant it to, sensitive values included. The job finds every compute that gets the setting, either from its own
definition or from its domain's Global Spark Settings, and appends the result to three Iceberg tables in
spark_catalog.iomete_system_db for a dashboard to read:

  spark_config_scan_runs      one row per run: when, what was searched, per-target outcome, counts
  spark_config_scan_findings  one row per affected compute (and one per domain whose Global Spark
                              Settings carry the key): who owns it, where the key sits, which
                              secrets and sensitive keys the compute references
  spark_config_scan_changes   each run against the last one: per open compute and per cluster,
                              whether it is worse, better, the same or new. The report mail is
                              these rows, and the next run compares with them

It runs as an IOMETE Spark job (python; main file local:///app/spark_config_scan.py in the job's image).
Spark is used only to write the tables; the scan itself is plain HTTPS against each cluster's REST API,
so one driver is enough. Run it on a laptop with --print to see the findings without Spark.

Configuration is read from the job's environment variables:

  SCAN_TARGETS         name=uri entries, separated by comma, semicolon or newline.
  SCAN_TOKEN_<NAME>    admin access token of each target. <NAME> is the target name in upper case
                       with every non-alphanumeric character replaced by '_'. The word TOKEN in the
                       name makes IOMETE mask the value in the console and the job log.
  SCAN_TARGETS_FILE    alternative to the two above: a CSV with name,uri,token rows (envs.csv).
  SCAN_KEY             config key to look for, case-insensitive glob, e.g. spark.log.level. Required.
  SCAN_VALUE           only values matching this case-insensitive glob, e.g. DEBUG. Empty or not set:
                       any value, so that the key being there at all is the finding.
  SCAN_TITLE           what the report mail, the Teams card and the Spark application are called.
                       Default "Compute config scan". Give each deployment its own when several run.
  SCAN_DATABASE        where the tables live. Default spark_catalog.iomete_system_db
  SCAN_RUNS_TABLE / SCAN_FINDINGS_TABLE / SCAN_CHANGES_TABLE   table names inside SCAN_DATABASE
  SCAN_SOURCE_CLUSTER  name of the cluster the job runs in; recorded in the runs table
  SCAN_WORKERS         concurrent reads per target when compute definitions must be read one by one
  SCAN_TIMEOUT         seconds one request to a cluster's API, to the mail server or to Teams may take.
                       Default 60
  SCAN_INSECURE        1 to skip TLS verification. SCAN_CA_BUNDLE: a CA file to verify against.
  SCAN_CONSOLE_URIS    name=uri entries: the URL people open a target's console at, when it differs
                       from the API URL in SCAN_TARGETS (the in-cluster gateway). Used for links.
  SCAN_DASHBOARD_DOMAIN  normally not needed. The link list of the SQL Editor dashboard is text in the
                       dashboard file, and the job rewrites it after every run so that it always
                       matches the tables. It finds the dashboards in the table
                       spark_config_scan_dashboards, where deploy_dashboards.py registers each one it
                       installs, and reaches them through the API of its own cluster
                       (SCAN_SOURCE_CLUSTER). This setting, with SCAN_DASHBOARD_WORKSPACE (shared,
                       personal) and SCAN_DASHBOARD_FOLDER, names one more dashboard, for one that
                       could not be registered.

  SCAN_EMAIL_TO        when set, the job mails a short report to these addresses (comma separated)
                       after every run that leaves something open: a compute with the setting, or a
                       cluster that was not scanned completely. It says what is new against the last
                       run, what is fixed and what is still open, laid out like a dashboard card. A
                       run that leaves nothing open sends no mail. The mail server and the sender are those of
                       IOMETE's own mail integration (Admin Console -> Email Config) in the job's
                       cluster (SCAN_SOURCE_CLUSTER), read through the API, so nothing else is set
                       here. One thing IOMETE does not hand out is the integration's password: when
                       the integration requires a login, SCAN_SMTP_PASSWORD must hold it (a domain
                       secret, like the tokens).

  SCAN_TEAMS_WEBHOOK   when set, the same report is posted to a Microsoft Teams channel as a card,
                       under the same rule (only after a run that leaves something open), with or
                       without SCAN_EMAIL_TO. The value is the URL of a Workflows webhook of the
                       channel ("when a Teams webhook request is received"). Whoever has the URL can
                       post to the channel, so it is a domain secret, like the tokens, and the job
                       never logs it.

  SCAN_AUDIT_WAIT_SECONDS
                       seconds the job waits after its last SQL statement before it exits (default
                       10, 0 turns it off), so that the Ranger audit plugin of the Spark image can
                       write the audit of this run's statements before the JVM shuts down. Without
                       the wait, the shutdown can interrupt an audit file being written to S3
                       (RangerORCAuditWriter: InterruptedIOException), and the last audit records of
                       the run are lost. 10 covers Ranger's default queue times (summary 5 s, batch
                       3 s); raise it if the cluster sets longer ones.

The scan reads the API only. It never changes a compute, never reads a secret's value, and masks
values of keys that look like credentials before logging or storing them. The one thing it writes
through an API is the link list of its own dashboard file: one that deploy_dashboards.py registered for
these tables, or that SCAN_DASHBOARD_DOMAIN names. The report mail
goes to the mail server of IOMETE's integration only, and holds names and links, never a config value.
"""

from __future__ import annotations

import argparse
import csv
import fnmatch
import html
import io
import json
import logging
import os
import re
import smtplib
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from email.utils import format_datetime, formataddr, make_msgid
from pathlib import Path
from typing import Any, Callable, Iterator, List, Mapping, Tuple

__version__ = "2.0.0"

DEFAULT_DATABASE = "spark_catalog.iomete_system_db"
DEFAULT_RUNS_TABLE = "spark_config_scan_runs"
DEFAULT_FINDINGS_TABLE = "spark_config_scan_findings"
DEFAULT_CHANGES_TABLE = "spark_config_scan_changes"
DASHBOARDS_TABLE = "spark_config_scan_dashboards"   # where deploy_dashboards.py registers a dashboard
DASHBOARD_FILE = "compute-config-scan.dash"     # written by deploy_dashboards.py
FORMER_DASHBOARD_FILES = ("spark-config-exposure.dash",)    # what an older deploy_dashboards.py called it
DASHBOARD_FOLDER = "compute-config-scan"
# Where an older deploy_dashboards.py put the dashboard, the latest first.
FORMER_DASHBOARD_FOLDERS = ("compute-debug-enabled-config-scan", "spark-config-scan")
LINKS_WIDGET = "links"                          # name of the dashboard text widget that holds the link list
WORKSPACES = {"shared": "IOMETE_DOMAIN_WORKSPACE", "personal": "IOMETE_PERSONAL_WORKSPACE"}
RUNNING_COMPUTE = ("ACTIVE", "STARTING")
SMTP_PORTS = {"STARTTLS": 587, "SSL": 465, "NONE": 25}   # security of IOMETE's mail integration -> usual port
MAIL_INTEGRATION = "/api/v1/admin/integrations/email"    # Admin Console -> Email Config
# Ranger holds audit events up to xasecure.audit.provider.summary.interval.ms (default 5000) in its summary
# queue and up to xasecure.audit.destination.hdfs.batch.interval.ms (default 3000) in its batch queue
# (apache/ranger AuditSummaryQueue, AuditQueue). The wait covers both, with some room.
DEFAULT_AUDIT_WAIT = 10
EMAIL_LIST_LIMIT = 25                                    # computes per status in the report mail
TEAMS_MAX_BYTES = 24_000                                 # of a post; Teams refuses a message over 28 KB
TEAMS_LIMITS = (EMAIL_LIST_LIMIT, 15, 10, 6, 3, 1, 0)    # list lengths tried until the card fits
TEAMS_SHORT_BOXES = 10                                   # cluster boxes of a card that did not fit even then
DEFAULT_TITLE = "Compute config scan"                    # of the report (SCAN_TITLE); the numbers are in the mail
SEP = " · "                                              # between the parts of a line of the mail
DEFAULT_WORKERS = 8
MAX_WORKERS = 32
PAGE_SIZE = 100
MAX_PAGES = 1000                                         # of one list; no list of an IOMETE cluster is that long
DEFAULT_TIMEOUT = 60                                     # seconds, of one request to an API or a mail server
MAX_TIMEOUT = 3600
MAX_AUDIT_WAIT = 300                                     # seconds; the most SCAN_AUDIT_WAIT_SECONDS may ask for
DEFAULT_WORKSPACE = "shared"
MAX_TITLE = 80                                           # characters of SCAN_TITLE: it is a mail subject
MAX_ERROR_BODY = 1000                                    # bytes read of an error response
MAX_ERROR_SHOWN = 300                                    # characters of it that go into an error text

RUNNING, SUCCEEDED, PARTIAL, FAILED = "RUNNING", "SUCCEEDED", "PARTIAL", "FAILED"
TARGET_OK, TARGET_FAILED = "OK", "FAILED"
SCOPE_COMPUTE, SCOPE_DOMAIN = "compute", "domain"
SCOPE_CLUSTER = "cluster"                                # changes table only
WORSE, BETTER, SAME, NEW = "WORSE", "BETTER", "SAME", "NEW"  # a run against the last one
NOT_RECHECKED = "not rechecked"                          # open before, and this run could not look
STARTED = "started since the last run"                   # had the setting while off, and runs now
STOPPED = "stopped since the last run"

EXIT_OK, EXIT_PROBLEMS, EXIT_CONFIG_ERROR = 0, 1, 2

RETRYABLE_STATUS = frozenset({502, 503, 504})
ADDRESS = re.compile(r"[^@\s<>]+@[^@\s<>]+")              # what SCAN_EMAIL_TO takes as a mail address
# An address that can go into a mailto: link as it is, in the HTML mail and in the Markdown of the Teams card.
LINK_ADDRESS = re.compile(r"[^@\s<>\"'()]+@[^@\s<>\"'()]+")
SENSITIVE = re.compile(r"secret|password|passwd|token|credential|access[._-]?key|private", re.IGNORECASE)
JAVA_OPT = re.compile(r"(?:^|\s)-D([^\s=]+)=(\S*)")
MASKED = "********"

# typing's List and Tuple, not list[...]: unlike an annotation these lines are run, so they must not need a new Python.
Columns = List[Tuple[str, str, str]]                     # (column, Spark SQL type, comment)
Place = Tuple[str, str, str]                             # (domain, workspace, folder) of an installed dashboard

log = logging.getLogger("spark_config_scan")


# -------
# Secrets
# -------


def mask(value: str | None) -> str:
    """Enough of a value to tell two apart, never the whole value."""
    if not value:
        return "-"
    if len(value) > 12:
        return f"{value[:4]}…{value[-4:]}"
    return f"{value[:max(1, min(4, len(value) // 3))]}…"


def shown(key: str, value: str | None) -> str | None:
    """A config value as it may be logged or stored: masked when the key looks like a credential."""
    if value is None:
        return None
    return mask(value) if SENSITIVE.search(key) else value


# -------
# Targets
# -------


@dataclass(frozen=True)
class Target:
    name: str
    uri: str
    token: str
    console_uri: str = ""  # where people open the console, if not at uri

    @property
    def console(self) -> str:
        return self.console_uri or self.uri


def name_uri_items(spec: str, what: str) -> Iterator[tuple[str, str]]:
    """The (name, uri) pairs of 'a=https://a,b=https://b': names lower-cased, no trailing slash."""
    for item in re.split(r"[,;\n]", spec or ""):
        item = item.strip()
        if not item:
            continue
        name, sep, uri = item.partition("=")
        name, uri = name.strip().lower(), uri.strip().rstrip("/")
        if not sep or not name or not uri:
            raise ValueError(f"{what} entry '{item}' must be name=uri")
        yield name, uri


def parse_uri_map(spec: str, what: str) -> dict[str, str]:
    """'a=https://a,b=https://b' -> {'a': 'https://a', ...}; a name given twice keeps its last uri."""
    return dict(name_uri_items(spec, what))


def env_name(target_name: str) -> str:
    return re.sub(r"[^A-Z0-9]", "_", target_name.upper())


def parse_targets(spec: str, env: Mapping[str, str]) -> list[Target]:
    """SCAN_TARGETS ('a=https://a,b=https://b') plus SCAN_TOKEN_A / SCAN_TOKEN_B."""
    targets: dict[str, Target] = {}
    for name, uri in name_uri_items(spec, "SCAN_TARGETS"):
        if name in targets:
            raise ValueError(f"SCAN_TARGETS lists '{name}' twice")
        token_var = f"SCAN_TOKEN_{env_name(name)}"
        token = (env.get(token_var) or "").strip()
        if not token:
            raise ValueError(f"{token_var} is not set for target '{name}'")
        targets[name] = Target(name, uri, token)
    if not targets:
        raise ValueError("SCAN_TARGETS is empty")
    return list(targets.values())


def load_targets_file(path: str | Path, require_token: bool = True) -> list[Target]:
    """name,uri,token rows, saved as UTF-8 (BOM or not) or Windows-1252.

    require_token=False lets a row leave the token empty (deploy_dashboards.py, which only needs the token
    of the cluster it installs into)."""
    raw = Path(path).read_bytes()
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            text = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise ValueError(f"{path}: not readable as UTF-8 or Windows-1252")
    reader = csv.DictReader(io.StringIO(text.replace(" ", " "), newline=""))
    missing = {"name", "uri", "token"} - {(h or "").strip().lower() for h in reader.fieldnames or []}
    if missing:
        raise ValueError(f"{path}: missing column(s) {', '.join(sorted(missing))}")
    targets: dict[str, Target] = {}
    for line_no, raw_row in enumerate(reader, start=2):
        if None in raw_row:     # csv puts what does not fit the header under the key None
            raise ValueError(f"{path}:{line_no}: more values than columns; put a value that contains a comma "
                             f"in double quotes")
        row = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}
        if not any(row.values()):
            continue
        name, uri, token = row["name"].lower(), row["uri"].rstrip("/"), row["token"]
        if not name or not uri or (require_token and not token):
            raise ValueError(f"{path}:{line_no}: name, uri and token are all required")
        if name in targets:
            raise ValueError(f"{path}:{line_no}: duplicate target name '{name}'")
        targets[name] = Target(name, uri, token)
    if not targets:
        raise ValueError(f"{path}: no targets")
    return list(targets.values())


# ----------
# API client
# ----------


class ApiError(RuntimeError):
    def __init__(self, method: str, url: str, status: int | None, body: str):
        self.status = status
        self.body = body
        where = f"HTTP {status}" if status is not None else "no response"
        super().__init__(f"{method} {url} -> {where}: {body[:MAX_ERROR_SHOWN]}")

    @property
    def environment_level(self) -> bool:
        """True when every request to this target would fail the same way.

        A 403 is not: a non-admin token is refused on some domains and allowed on others, and the
        scan should still cover what it can (the target is then reported as FAILED, i.e. incomplete).
        """
        return self.status is None or self.status == 401


def short_network_error(exc: Exception, timeout: float) -> str:
    text = str(exc)
    if isinstance(exc, TimeoutError) or "timed out" in text:
        return f"timed out after {timeout:g}s"
    if isinstance(exc, ssl.SSLError) or "CERTIFICATE_VERIFY_FAILED" in text:
        match = re.search(r"certificate verify failed: ([^(')\"]+)", text)
        reason = match.group(1).strip() if match else "TLS handshake failed"
        return f"SSL: {reason} (set SCAN_CA_BUNDLE, or SCAN_INSECURE=1)"
    match = re.search(r"\[Errno -?\d+\] ([^'\")>]+)", text)
    if match:
        return match.group(1).strip().lower()
    if "Name or service not known" in text or "nodename nor servname" in text:
        return "host not found"
    return text[:200] or type(exc).__name__


def tls_context(insecure: bool = False, ca_bundle: str | None = None) -> ssl.SSLContext:
    """How every connection of the job checks the other side: the system's CAs or ca_bundle, or not at all."""
    context = ssl.create_default_context(cafile=ca_bundle or None)
    if insecure:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Follows no redirect, so that the server's 3xx comes back as the error it is here.

    urllib would follow it and send the headers of the request along, the token among them, to whatever
    address the answer names: the login host of a proxy in front of the API, or the same host on plain http."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ARG002 - urllib's signature
        return None


class ApiClient:
    """Minimal IOMETE REST client on urllib (no third-party packages inside the Spark image).

    Retries network errors and gateway errors (502/503/504) only. A redirect is an error (NoRedirect): the
    token goes to the address of the target and nowhere else.
    """

    def __init__(self, target: Target, timeout: float = DEFAULT_TIMEOUT, retries: int = 2, retry_delay: float = 3,
                 insecure: bool = False, ca_bundle: str | None = None):
        self.target = target
        self.timeout = timeout
        self.retries = retries
        self.retry_delay = retry_delay
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(context=tls_context(insecure, ca_bundle)), NoRedirect())

    def url(self, path: str) -> str:
        return self.target.uri + path

    def request(self, method: str, path: str, body: Any = None) -> Any:
        url = self.url(path)
        last_error: ApiError | None = None
        for attempt in range(self.retries + 1):
            data = json.dumps(body).encode() if body is not None else None
            headers = {"Authorization": f"Bearer {self.target.token}", "Accept": "application/json"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, method=method, headers=headers)
            try:
                with self.opener.open(req, timeout=self.timeout) as response:
                    raw = response.read()
                    status = getattr(response, "status", 200)
                return self.parsed(method, url, status, raw)
            except urllib.error.HTTPError as exc:
                answer = exc.read()[:MAX_ERROR_BODY].decode("utf-8", errors="replace")
                if 300 <= exc.code < 400:
                    answer = redirect_text(exc.headers.get("Location"))
                if self.target.token:   # a server that echoes the request must not put the token into an error
                    answer = answer.replace(self.target.token, MASKED)
                last_error = ApiError(method, url, exc.code, answer)
                if exc.code not in RETRYABLE_STATUS:
                    raise last_error from None
            except (OSError, ValueError) as exc:  # URLError, socket and SSL errors, a URL urllib cannot use
                last_error = ApiError(method, url, None, short_network_error(exc, self.timeout))
            if attempt < self.retries:
                reason = last_error.body if last_error.status is None else f"HTTP {last_error.status}"
                log.warning("%s %s: %s; retry %d/%d in %gs", method, url, reason, attempt + 1, self.retries,
                            self.retry_delay)
                time.sleep(self.retry_delay)
        assert last_error is not None
        raise last_error

    def parsed(self, method: str, url: str, status: int, raw: bytes) -> Any:
        """The JSON of an answer; None for an empty one.

        An answer that is something else (the login page of a proxy in front of the API, say) is an error
        with the status the server gave: the cluster did answer, so it is not "no response", and asking
        again would get the same page."""
        if not raw.strip():
            return None
        try:
            return json.loads(raw)
        except ValueError:
            start = " ".join(raw[:MAX_ERROR_BODY].decode("utf-8", errors="replace").split())[:120]
            if self.target.token:
                start = start.replace(self.target.token, MASKED)
            raise ApiError(method, url, status, f"the answer is not JSON: {start}") from None

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def post(self, path: str, body: Any = None) -> Any:
        return self.request("POST", path, body if body is not None else {})

    def put(self, path: str, body: Any) -> Any:
        return self.request("PUT", path, body)


def redirect_text(location: str | None) -> str:
    """The error text of a redirect: where it points, without the query, which may carry anything."""
    where = (location or "").split("?")[0].split("#")[0][:200] or "an address it does not name"
    return (f"redirected to {where}, not followed: the token is sent to the address of the target only. "
            f"If the API has moved, give the target its new address")


def items_of(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        return payload.get("items") or []
    return []


def paged(api: ApiClient, path: str) -> Iterator[dict[str, Any]]:
    """Every item of a list the API hands out in pages.

    The pages end at the total the answer gives. An answer without a total ends them with the first page
    that is not full, and a bare list is not paged at all."""
    sep = "&" if "?" in path else "?"
    page, seen, previous = 0, 0, None
    while True:
        payload = api.get(f"{path}{sep}page={page}&size={PAGE_SIZE}")
        batch = items_of(payload)
        if page and batch == previous:      # the server takes no page number and gave the same items again
            return
        yield from batch
        seen += len(batch)
        total = payload.get("total") if isinstance(payload, dict) else seen
        if not batch or (len(batch) < PAGE_SIZE if total is None else seen >= total) or page + 1 >= MAX_PAGES:
            return
        page, previous = page + 1, batch


def error_detail(exc: ApiError) -> str:
    return f"HTTP {exc.status}: {exc.body[:MAX_ERROR_SHOWN]}" if exc.status else f"no response: {exc.body}"


# ---------
# Matching
# ---------


@dataclass(frozen=True)
class Entry:
    where: str          # sparkConf, envVars, javaOptions, sparkConfSecrets, envSecrets, domainSettings, domainSecret
    key: str
    value: str | None   # None: a secret, whose value can't be read


PLAIN_PLACES = ("sparkConf", "envVars", "javaOptions")     # Entry.where of a compute's readable settings
SECRET_PLACES = ("sparkConfSecrets", "envSecrets")         # ... of the secrets a compute references
DOMAIN_PLACES = ("domainSettings", "domainSecret")         # ... of what a compute gets from its domain


def text(value: Any) -> str:
    return "" if value is None else str(value)


def config_entries(spark_config: dict[str, Any]) -> list[Entry]:
    """Every key in a compute's sparkConfig."""
    entries: list[Entry] = []
    for key, value in (spark_config.get("sparkConf") or {}).items():
        entries.append(Entry("sparkConf", str(key), text(value)))
    for key, value in (spark_config.get("envVars") or {}).items():
        entries.append(Entry("envVars", str(key), text(value)))
    for key, value in JAVA_OPT.findall(str(spark_config.get("javaOptions") or "")):
        entries.append(Entry("javaOptions", key, value))
    for where in SECRET_PLACES:
        for secret in spark_config.get(where) or []:
            key = secret.get("key") if isinstance(secret, dict) else secret
            entries.append(Entry(where, str(key or ""), None))
    return entries


def domain_entries(properties: list[dict[str, Any]]) -> list[Entry]:
    return [Entry("domainSecret" if p.get("isSecret") else "domainSettings", str(p.get("key") or ""),
                  None if p.get("isSecret") else text(p.get("value")))
            for p in properties]


@dataclass(frozen=True)
class Matcher:
    key: str
    value: str | None = None  # None or "": any value

    def key_matches(self, key: str) -> bool:
        return fnmatch.fnmatchcase(key.lower(), self.key.lower())

    def value_matches(self, value: str | None) -> bool:
        if not self.value:
            return True
        return value is not None and fnmatch.fnmatchcase(value.strip().lower(), self.value.lower())

    def matches(self, entry: Entry) -> bool:
        """A secret whose key matches counts: its value can't be read, so it may hold the value."""
        return self.key_matches(entry.key) and (entry.value is None or self.value_matches(entry.value))


UNREADABLE = "secret: value can't be read through the API; check it by hand"


# --------
# Findings
# --------


@dataclass
class Finding:
    cluster: str
    cluster_uri: str
    domain_id: str
    domain_name: str
    domain_owners: list[str]
    scope: str                       # compute or domain
    config_key: str
    config_value: str | None
    found_in: str                    # sparkConf, envVars, javaOptions, domainSettings, ... (see Entry.where)
    detail: str = ""
    compute_id: str | None = None
    compute_name: str | None = None
    compute_namespace: str | None = None
    compute_status: str | None = None
    created_by: str | None = None
    created_by_email: str | None = None
    updated_by: str | None = None
    updated_by_email: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    secret_refs: list[str] = field(default_factory=list)
    sensitive_keys: list[str] = field(default_factory=list)


@dataclass
class TargetResult:
    name: str
    uri: str
    status: str = TARGET_OK
    domains_scanned: int = 0
    computes_scanned: int = 0
    computes_affected: int = 0
    domains_affected: int = 0
    duration_ms: int = 0
    error: str | None = None
    findings: list[Finding] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)  # resources that couldn't be read
    # Ids of the domains this scan could not read completely; None when it did not get through the cluster
    # at all. Not stored: the report needs it to tell a compute that is fixed from one it could not look at.
    unread: set[str] | None = field(default_factory=set)


def parse_time(value: Any) -> datetime | None:
    """'2026-11-30T15:17:25.232966Z' (any fraction length) -> aware datetime, else None."""
    if not value or not isinstance(value, str):
        return None
    s = value.strip().replace("Z", "+00:00")
    s = re.sub(r"(\.\d{6})\d+", r"\1", s)
    try:
        parsed = datetime.fromisoformat(s)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def owner_names(owners: Any) -> list[str]:
    names = []
    for o in owners or []:
        if isinstance(o, dict):
            names.append(str(o.get("email") or o.get("username") or o.get("name") or o.get("id") or ""))
        else:
            names.append(str(o))
    return [n for n in names if n]


def load_users(api: ApiClient) -> dict[str, str]:
    """username -> email, best effort (needs an admin token; empty when not allowed)."""
    try:
        return {str(u.get("username") or ""): str(u.get("email") or "")
                for u in paged(api, "/api/v1/users") if u.get("username")}
    except ApiError as exc:
        if exc.status is None:  # the cluster is gone. A refusal, whatever its status, only costs the emails
            raise
        log.warning("%s: user list not readable (%s); owner emails will be empty", api.target.name, error_detail(exc))
        return {}


def domain_settings_path(domain: str) -> str:
    return f"/api/v1/domains/{domain}/spark/settings/properties"


def scan_target(api: ApiClient, matcher: Matcher, workers: int = DEFAULT_WORKERS) -> TargetResult:
    """Scan one cluster: every domain's Global Spark Settings and every live compute."""
    target = api.target
    result = TargetResult(target.name, target.uri)
    started = time.monotonic()
    try:
        domains = [d for d in items_of(api.get("/api/v1/admin/domains")) if d.get("id")]
        log.info("%s: %d domain(s)", target.name, len(domains))
        users = load_users(api)
        for domain in domains:
            scan_domain(api, domain, users, matcher, workers, result)
    except ApiError as exc:
        result.status = TARGET_FAILED
        result.error = error_detail(exc)
        result.unread = None
        log.error("%s: scan failed: %s", target.name, result.error)
    except Exception as exc:  # noqa: BLE001 - e.g. an answer of a shape the scan does not know: this cluster only
        result.status = TARGET_FAILED
        result.error = f"scan broke off: {type(exc).__name__}: {exc}".replace(target.token or MASKED, MASKED)[
            :MAX_ERROR_SHOWN]
        result.unread = None
        log.exception("%s: scan broke off", target.name)
    finally:
        result.duration_ms = int((time.monotonic() - started) * 1000)
    if result.problems and result.status == TARGET_OK:
        result.status = TARGET_FAILED
        result.error = f"{len(result.problems)} resource(s) not readable: " + "; ".join(result.problems)[:900]
    result.computes_affected = len({f.compute_id for f in result.findings if f.scope == SCOPE_COMPUTE})
    result.domains_affected = len({f.domain_id for f in result.findings if f.scope == SCOPE_DOMAIN})
    return result


def mark_unreadable(api: ApiClient, result: TargetResult, domain_id: str, what: str, exc: ApiError) -> None:
    """Record a resource of a domain that the scan could not read, and go on with the rest.
    An error that every request to the cluster would meet is raised instead: it ends the scan of the target."""
    if exc.environment_level:
        raise exc
    detail = error_detail(exc)
    result.problems.append(f"{domain_id} {what}: {detail}")
    if result.unread is not None:
        result.unread.add(domain_id)
    log.error("%s/%s: %s not readable: %s", api.target.name, domain_id, what, detail)


def with_spark_config(api: ApiClient, domain_id: str, computes: list[dict[str, Any]], workers: int,
                      result: TargetResult) -> list[dict[str, Any]]:
    """The computes with their sparkConfig. Older releases list computes without it: those are read one by
    one, and a compute whose definition cannot be read is left out and recorded as unreadable."""
    missing = [c for c in computes if "sparkConfig" not in c and c.get("id")]
    if not missing:
        return computes
    log.info("%s/%s: reading %d compute definition(s), %d at a time", api.target.name, domain_id, len(missing),
             workers)

    def read(compute: dict[str, Any]) -> Any:
        try:
            return api.get(f"/api/v2/domains/{domain_id}/compute/{compute['id']}")
        except ApiError as exc:
            return exc

    with ThreadPoolExecutor(max_workers=max(1, min(workers, MAX_WORKERS))) as pool:
        answers = list(pool.map(read, missing))
    detailed: dict[str, dict[str, Any]] = {}
    for compute, answer in zip(missing, answers):
        if isinstance(answer, ApiError):
            mark_unreadable(api, result, domain_id, f"compute {compute.get('name') or compute['id']}", answer)
        else:
            detailed[compute["id"]] = answer
    return [c if "sparkConfig" in c else detailed[c["id"]] for c in computes
            if "sparkConfig" in c or c.get("id") in detailed]


def compute_findings(compute: dict[str, Any], base: dict[str, Any], domain_matches: list[Entry],
                     users: dict[str, str], matcher: Matcher) -> list[Finding]:
    """One finding per place a compute gets the key from: its own definition, and its domain's settings
    unless its own sparkConf sets the same key. base: the cluster and domain fields of the findings."""
    entries = config_entries(compute.get("sparkConfig") or {})
    own = {e.key.lower() for e in entries if e.where == "sparkConf"}
    found = [e for e in entries if matcher.matches(e)]
    found += [e for e in domain_matches if e.key.lower() not in own]  # the compute's own value takes precedence
    if not found:
        return []
    created_by, updated_by = str(compute.get("createdBy") or ""), str(compute.get("updatedBy") or "")
    info = dict(
        compute_id=str(compute.get("id") or ""), compute_name=str(compute.get("name") or ""),
        compute_namespace=str(compute.get("namespace") or ""), compute_status=str(compute.get("driverStatus") or ""),
        created_by=created_by, created_by_email=users.get(created_by) or None,
        updated_by=updated_by, updated_by_email=users.get(updated_by) or None,
        created_at=parse_time(compute.get("createdAt")), updated_at=parse_time(compute.get("updatedAt")),
        secret_refs=sorted({e.key for e in entries if e.where in SECRET_PLACES and e.key}),
        sensitive_keys=sorted({e.key for e in entries if e.where in PLAIN_PLACES and SENSITIVE.search(e.key)}),
    )

    def detail(entry: Entry) -> str:
        if entry.value is None:
            return UNREADABLE
        return "inherited from the domain's Global Spark Settings" if entry.where in DOMAIN_PLACES else ""

    return [Finding(**base, **info, scope=SCOPE_COMPUTE, config_key=e.key, config_value=shown(e.key, e.value),
                    found_in=e.where, detail=detail(e)) for e in found]


def scan_domain(api: ApiClient, domain: dict[str, Any], users: dict[str, str], matcher: Matcher,
                workers: int, result: TargetResult) -> None:
    """One domain into result: its Global Spark Settings, then every live compute."""
    target = api.target
    domain_id = str(domain["id"])
    base = dict(cluster=target.name, cluster_uri=target.console, domain_id=domain_id,
                domain_name=str(domain.get("name") or domain_id), domain_owners=owner_names(domain.get("owners")))

    domain_matches: list[Entry] = []
    try:
        settings = domain_entries(items_of(api.get(domain_settings_path(domain_id))))
        domain_matches = [e for e in settings if matcher.matches(e)]
    except ApiError as exc:
        mark_unreadable(api, result, domain_id, "Global Spark Settings", exc)
    for e in domain_matches:
        result.findings.append(Finding(**base, scope=SCOPE_DOMAIN, config_key=e.key, config_value=shown(e.key, e.value),
                                       found_in=e.where, detail=UNREADABLE if e.value is None else
                                       "domain Global Spark Settings: every compute of the domain gets this key"))
        log.warning("%s/%s: domain settings %s=%s", target.name, domain_id, e.key, shown(e.key, e.value))

    try:
        computes = [c for c in items_of(api.get(f"/api/v2/domains/{domain_id}/compute")) if not c.get("isDeleted")]
    except ApiError as exc:
        mark_unreadable(api, result, domain_id, "compute list", exc)
        return
    result.domains_scanned += 1

    for compute in with_spark_config(api, domain_id, computes, workers, result):
        if compute.get("isDeleted"):    # a definition read one by one can say so when the list did not
            continue
        result.computes_scanned += 1
        for f in compute_findings(compute, base, domain_matches, users, matcher):
            result.findings.append(f)
            log.warning("%s/%s compute %s (%s, by %s): %s %s=%s", target.name, domain_id, f.compute_name,
                        f.compute_status, f.created_by, f.found_in, f.config_key, f.config_value)


# -----------
# Run summary
# -----------


@dataclass
class Run:
    run_id: str
    started_at: datetime
    scanner_cluster: str
    config_key: str
    config_value: str | None
    status: str = RUNNING
    ended_at: datetime | None = None
    targets_total: int = 0
    targets_failed: int = 0
    domains_scanned: int = 0
    computes_scanned: int = 0
    computes_affected: int = 0
    findings_count: int = 0
    targets: list[TargetResult] = field(default_factory=list)
    error: str | None = None
    scanner_version: str = __version__
    title: str = DEFAULT_TITLE          # of the report (SCAN_TITLE); not stored

    def finish(self, results: list[TargetResult], error: str | None = None) -> None:
        self.targets = results
        self.ended_at = now()
        self.targets_total = len(results)
        self.targets_failed = sum(1 for r in results if r.status != TARGET_OK)
        self.domains_scanned = sum(r.domains_scanned for r in results)
        self.computes_scanned = sum(r.computes_scanned for r in results)
        self.computes_affected = sum(r.computes_affected for r in results)
        self.findings_count = sum(len(r.findings) for r in results)
        self.error = error
        if error:
            self.status = FAILED
        elif self.targets_failed:
            # FAILED means nothing was read. A run whose every cluster is incomplete still has findings.
            read_something = self.targets_failed < self.targets_total or self.domains_scanned > 0
            self.status = PARTIAL if read_something else FAILED
        else:
            self.status = SUCCEEDED

    @property
    def findings(self) -> list[Finding]:
        return [f for r in self.targets for f in r.findings]


def now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


# ---------------
# Iceberg tables
# ---------------

# (column, Spark SQL type, comment). The same list builds the DDL and the DataFrame schema.
RUN_COLUMNS: Columns = [
    ("run_id", "string", "Unique id of the scan run; findings rows carry the same id"),
    ("started_at", "timestamp", "When the run started (UTC); partition column"),
    ("ended_at", "timestamp", "When the run ended (UTC); null while it is running"),
    ("status", "string", "RUNNING, SUCCEEDED, PARTIAL (some target failed) or FAILED"),
    ("scanner_cluster", "string", "Name of the IOMETE cluster the job ran in"),
    ("scanner_version", "string", "Version of spark_config_scan.py"),
    ("config_key", "string", "Config key pattern that was searched (case-insensitive glob)"),
    ("config_value", "string", "Value pattern that was searched; null means any value"),
    ("targets_total", "int", "Number of clusters in the target list"),
    ("targets_failed", "int", "Clusters that could not be scanned completely"),
    ("domains_scanned", "int", "Domains whose computes were listed, over all targets"),
    ("computes_scanned", "int", "Live computes checked, over all targets"),
    ("computes_affected", "int", "Computes with at least one finding"),
    ("findings", "int", "Rows written to the findings table for this run"),
    ("targets", "array<struct<name:string,uri:string,status:string,domains_scanned:int,computes_scanned:int,"
                "computes_affected:int,duration_ms:bigint,error:string>>",
     "Outcome per target cluster; error says why a target is FAILED"),
    ("error", "string", "Error that stopped the whole run, if any"),
]

FINDING_COLUMNS: Columns = [
    ("run_id", "string", "Id of the scan run (spark_config_scan_runs.run_id)"),
    ("scanned_at", "timestamp", "When the run started (UTC); partition column"),
    ("cluster", "string", "Target cluster name, as listed in SCAN_TARGETS"),
    ("cluster_uri", "string", "URL of the target cluster console (its API URL unless SCAN_CONSOLE_URIS says otherwise)"),
    ("domain_id", "string", "Domain id"),
    ("domain_name", "string", "Domain display name"),
    ("domain_owners", "array<string>", "Domain owners (usernames or emails): who to inform about the domain"),
    ("scope", "string", "compute: an affected compute. domain: the Global Spark Settings of the domain carry the key"),
    ("compute_id", "string", "Compute id (null for scope=domain)"),
    ("compute_name", "string", "Compute name"),
    ("compute_namespace", "string", "Kubernetes namespace (data plane) the compute runs in"),
    ("compute_status", "string", "driverStatus at scan time: ACTIVE, STOPPED, STARTING, ..."),
    ("created_by", "string", "Username that created the compute: the person to inform"),
    ("created_by_email", "string", "Email of created_by, when the user list is readable"),
    ("updated_by", "string", "Username that last changed the compute"),
    ("updated_by_email", "string", "Email of updated_by, when the user list is readable"),
    ("created_at", "timestamp", "When the compute was created"),
    ("updated_at", "timestamp", "When the compute was last changed"),
    ("config_key", "string", "The config key that matched"),
    ("config_value", "string", "Its value; masked when the key looks like a credential; null for a secret"),
    ("found_in", "string", "Where the key sits: sparkConf, envVars, javaOptions, sparkConfSecrets, envSecrets, "
                           "domainSettings, domainSecret"),
    ("detail", "string", "Extra context, e.g. inherited from the domain, or a secret that could not be checked"),
    ("secret_refs", "array<string>", "Keys of the secrets the compute references (sparkConfSecrets and envSecrets): "
                                     "the credentials the compute is given"),
    ("sensitive_keys", "array<string>", "Plain sparkConf/envVars/javaOptions keys that look like credentials"),
]


CHANGE_COLUMNS: Columns = [
    ("run_id", "string", "Id of the scan run (spark_config_scan_runs.run_id)"),
    ("scanned_at", "timestamp", "When the run started (UTC); partition column"),
    ("compared_run_id", "string", "The run this one is compared with: the latest earlier run that wrote to this "
                                  "table. Null for the first run"),
    ("scope", "string", "compute: a compute with the setting. cluster: a target cluster and how much of it was read"),
    ("change", "string", "Against the compared run: WORSE, BETTER or SAME, or NEW when there is nothing to compare "
                         "with"),
    ("detail", "string", "Why, in words: has the setting now, started since the last run, not rechecked, "
                         "unreachable, ..."),
    ("is_open", "boolean", "True while it is still to be dealt with: a compute that has the setting or could not be "
                           "rechecked, a cluster that is not scanned completely. The next run compares with the "
                           "open rows"),
    ("open_since", "timestamp", "Start of the run that first reported it open; kept for as long as it stays open. "
                                "Null for a cluster that is scanned completely"),
    ("last_seen", "timestamp", "Start of the last run that saw it: found the compute with the setting, or read at "
                               "least part of the cluster. Null if no run did"),
    ("cluster", "string", "Target cluster name, as listed in SCAN_TARGETS"),
    ("cluster_uri", "string", "URL of the target cluster"),
    ("domain_id", "string", "Domain id (null for scope=cluster)"),
    ("domain_name", "string", "Domain display name"),
    ("compute_id", "string", "Compute id (null for scope=cluster)"),
    ("compute_name", "string", "Compute name"),
    ("compute_status", "string", "driverStatus when the compute was last seen: ACTIVE, STOPPED, STARTING, ..."),
    ("contact", "string", "Who to talk to: who last changed the compute, else who created it; the email when known"),
]


# A dashboard registers itself here when deploy_dashboards.py installs it. Its link list is text inside
# the dashboard file, so somebody has to rewrite it after every run, and that must not depend on how the
# job happens to be deployed: whichever job fills the tables finds the dashboards built on them here.
DASHBOARD_COLUMNS: Columns = [
    ("domain", "string", "Domain whose SQL workspace holds the dashboard, in the cluster the job runs in"),
    ("workspace", "string", "shared or personal"),
    ("folder", "string", "Folder of the dashboard file in that workspace"),
    ("file", "string", "Name of the dashboard file"),
    ("runs_table", "string", "Name of the runs table the dashboard reads. A job rewrites the link list of the "
                             "dashboards built on its own tables only"),
    ("registered_at", "timestamp", "When deploy_dashboards.py last installed it (UTC)"),
]


def ddl(columns: Columns) -> str:
    return ", ".join(f"{name} {typ}" for name, typ, _ in columns)


def sql_text(value: str) -> str:
    """A string literal body for Spark SQL: Spark escapes quotes with a backslash, not by doubling."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


def create_table_sql(table: str, columns: Columns, partition_column: str | None) -> str:
    cols = ",\n  ".join(f"{name} {typ} COMMENT '{sql_text(comment)}'" for name, typ, comment in columns)
    return (f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols}\n) USING iceberg\n"
            + (f"PARTITIONED BY (days({partition_column}))\n" if partition_column else "") +
            f"TBLPROPERTIES ('format-version' = '2', 'write.metadata.delete-after-commit.enabled' = 'true')")


def run_row(run: Run) -> tuple:
    targets = [(r.name, r.uri, r.status, r.domains_scanned, r.computes_scanned, r.computes_affected, r.duration_ms,
                r.error) for r in run.targets]
    return (run.run_id, run.started_at, run.ended_at, run.status, run.scanner_cluster, run.scanner_version,
            run.config_key, run.config_value or None, run.targets_total, run.targets_failed, run.domains_scanned,
            run.computes_scanned, run.computes_affected, run.findings_count, targets, run.error)


def finding_row(run: Run, f: Finding) -> tuple:
    return (run.run_id, run.started_at, f.cluster, f.cluster_uri, f.domain_id, f.domain_name, f.domain_owners,
            f.scope, f.compute_id, f.compute_name, f.compute_namespace, f.compute_status, f.created_by,
            f.created_by_email, f.updated_by, f.updated_by_email, f.created_at, f.updated_at, f.config_key,
            f.config_value, f.found_in, f.detail or None, f.secret_refs, f.sensitive_keys)


class IcebergWriter:
    """Writes the three tables through a SparkSession (or anything with .sql() and .createDataFrame())."""

    def __init__(self, spark: Any, database: str, runs_table: str, findings_table: str,
                 changes_table: str = DEFAULT_CHANGES_TABLE):
        self.spark = spark
        self.database = database
        self.runs = f"{database}.{runs_table}"
        self.findings = f"{database}.{findings_table}"
        self.changes = f"{database}.{changes_table}"
        self.dashboards = f"{database}.{DASHBOARDS_TABLE}"
        self.runs_table = runs_table

    def ensure_tables(self) -> None:
        try:
            self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.database}")
        except Exception as exc:  # the system database usually exists already; a denied CREATE is fine
            log.warning("CREATE DATABASE IF NOT EXISTS %s failed (%s); continuing", self.database, exc)
        self.spark.sql(create_table_sql(self.runs, RUN_COLUMNS, "started_at"))
        self.spark.sql(create_table_sql(self.findings, FINDING_COLUMNS, "scanned_at"))
        self.spark.sql(create_table_sql(self.changes, CHANGE_COLUMNS, "scanned_at"))
        self.spark.sql(create_table_sql(self.dashboards, DASHBOARD_COLUMNS, None))

    def start_run(self, run: Run) -> None:
        self._df([run_row(run)], RUN_COLUMNS).writeTo(self.runs).append()
        log.info("run %s recorded as %s in %s", run.run_id, run.status, self.runs)

    def write_findings(self, run: Run) -> None:
        rows = [finding_row(run, f) for f in run.findings]
        if rows:
            self._df(rows, FINDING_COLUMNS).writeTo(self.findings).append()
        log.info("%d finding row(s) written to %s", len(rows), self.findings)

    def finish_run(self, run: Run) -> None:
        """Replace the RUNNING row. If MERGE is not possible, append a second row: the latest row per run_id wins."""
        df = self._df([run_row(run)], RUN_COLUMNS)
        view = f"scan_run_{run.run_id.replace('-', '')}"
        try:
            df.createOrReplaceTempView(view)
            self.spark.sql(f"MERGE INTO {self.runs} t USING {view} s ON t.run_id = s.run_id "
                           f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        except Exception as exc:
            log.warning("MERGE INTO %s failed (%s); appending the final row instead", self.runs, exc)
            df.writeTo(self.runs).append()
        log.info("run %s finished: %s", run.run_id, run.status)

    def read_back(self, run: Run) -> tuple[int, int]:
        """How many rows the runs table and the findings table hold for this run."""
        rid = sql_text(run.run_id)

        def rows_of(table: str) -> int:
            return int(self.spark.sql(f"SELECT count(*) AS n FROM {table} WHERE run_id = '{rid}'").collect()[0][0])
        return rows_of(self.runs), rows_of(self.findings)

    def previous_changes(self, run: Run) -> list[dict[str, Any]]:
        """The rows the last run wrote to the changes table: what this run is compared with.

        "The last run" is the latest other run that has rows here. A run writes a row per target cluster, so
        only a run that stopped before it could compare is skipped, and then the one before it counts."""
        # Timestamps come back as epoch seconds: collect() would turn them into the driver's local time.
        select = ", ".join(f"unix_timestamp({c}) AS {c}" if typ == "timestamp" else c for c, typ, _ in CHANGE_COLUMNS)
        rows = self.spark.sql(
            f"SELECT {select} FROM {self.changes} WHERE run_id = (SELECT max_by(run_id, scanned_at) "
            f"FROM {self.changes} WHERE run_id <> '{sql_text(run.run_id)}')").collect()

        def value(row: Any, column: str, typ: str) -> Any:
            v = row[column]
            return datetime.fromtimestamp(int(v), timezone.utc) if typ == "timestamp" and v is not None else v
        return [{c: value(r, c, typ) for c, typ, _ in CHANGE_COLUMNS} for r in rows]

    def registered_dashboards(self) -> list[Place]:
        """(domain, workspace, folder) of every installed dashboard that reads this job's tables."""
        rows = self.spark.sql(f"SELECT DISTINCT domain, workspace, folder FROM {self.dashboards} "
                              f"WHERE runs_table = '{sql_text(self.runs_table)}'").collect()
        return sorted((str(r["domain"]), str(r["workspace"]), str(r["folder"])) for r in rows)

    def write_changes(self, comparison: Comparison) -> None:
        rows = [tuple(r[c] for c, _, _ in CHANGE_COLUMNS) for r in comparison.rows]
        if rows:
            self._df(rows, CHANGE_COLUMNS).writeTo(self.changes).append()
        log.info("%d change row(s) written to %s", len(rows), self.changes)

    def _df(self, rows: list[tuple], columns: Columns) -> Any:
        return self.spark.createDataFrame(rows, schema=ddl(columns))


def build_spark(app_name: str) -> Any:
    from pyspark.sql import SparkSession  # imported here so --print works without pyspark

    return SparkSession.builder.appName(app_name).getOrCreate()


# --------
# Settings
# --------


@dataclass
class Settings:
    targets: list[Target]
    key: str = ""                         # the config key looked for (SCAN_KEY); from_env requires one
    value: str | None = None              # None: any value
    title: str = DEFAULT_TITLE
    database: str = DEFAULT_DATABASE
    runs_table: str = DEFAULT_RUNS_TABLE
    findings_table: str = DEFAULT_FINDINGS_TABLE
    changes_table: str = DEFAULT_CHANGES_TABLE
    scanner_cluster: str = ""
    workers: int = DEFAULT_WORKERS
    insecure: bool = False
    ca_bundle: str | None = None
    timeout: float = DEFAULT_TIMEOUT
    dashboard_domain: str = ""            # set: refresh the dashboard link list there after each run
    dashboard_workspace: str = DEFAULT_WORKSPACE
    dashboard_folder: str = DASHBOARD_FOLDER
    email_to: list[str] = field(default_factory=list)   # set: mail the report there after each run
    smtp_password: str = field(default="", repr=False)  # of IOMETE's mail integration, when it wants a login
    teams_webhook: str = field(default="", repr=False)  # set: post the report to this Teams channel too
    audit_wait: float = DEFAULT_AUDIT_WAIT              # seconds before exit, for the Ranger audit (0: none)

    @classmethod
    def from_env(cls, env: Mapping[str, str], args: argparse.Namespace) -> "Settings":
        targets = target_settings(env, args)
        workspace = (env.get("SCAN_DASHBOARD_WORKSPACE") or DEFAULT_WORKSPACE).strip().lower()
        if workspace not in WORKSPACES:
            raise ValueError(f"SCAN_DASHBOARD_WORKSPACE must be one of {', '.join(sorted(WORKSPACES))}")
        key = (args.key or env.get("SCAN_KEY") or "").strip()
        if not key:
            raise ValueError("set SCAN_KEY (or --key) to the config key to look for, e.g. spark.log.level")
        value = env.get("SCAN_VALUE", "") if args.value is None else args.value
        title = " ".join((env.get("SCAN_TITLE") or DEFAULT_TITLE).split())
        if len(title) > MAX_TITLE:
            raise ValueError(f"SCAN_TITLE must be at most {MAX_TITLE} characters")
        try:
            workers = int(env.get("SCAN_WORKERS") or DEFAULT_WORKERS)
        except ValueError:
            workers = 0
        if not 1 <= workers <= MAX_WORKERS:
            raise ValueError(f"SCAN_WORKERS must be 1..{MAX_WORKERS}")
        timeout = timeout_setting(env)
        insecure = str(env.get("SCAN_INSECURE", "")).strip().lower() in {"1", "true", "yes"} or args.insecure
        ca_bundle = args.ca_bundle or env.get("SCAN_CA_BUNDLE") or None
        if insecure and ca_bundle:
            raise ValueError("use either SCAN_INSECURE or SCAN_CA_BUNDLE, not both")
        if ca_bundle and not Path(ca_bundle).is_file():
            raise ValueError(f"SCAN_CA_BUNDLE file not found: {ca_bundle}")
        email = email_settings(env)
        audit_wait = audit_wait_setting(env)
        scanner_cluster = (env.get("SCAN_SOURCE_CLUSTER") or env.get("HOSTNAME") or "").strip()
        if email and scanner_cluster.lower() not in {t.name for t in targets}:
            raise ValueError(f"SCAN_EMAIL_TO needs SCAN_SOURCE_CLUSTER ('{scanner_cluster}') to be one of the "
                             f"targets: the mail server is the one configured in that cluster")
        return cls(
            **email, **teams_settings(env),
            targets=targets, key=key, value=(value or "").strip() or None, title=title,
            database=(args.database or env.get("SCAN_DATABASE") or DEFAULT_DATABASE).strip(),
            runs_table=(env.get("SCAN_RUNS_TABLE") or DEFAULT_RUNS_TABLE).strip(),
            findings_table=(env.get("SCAN_FINDINGS_TABLE") or DEFAULT_FINDINGS_TABLE).strip(),
            changes_table=(env.get("SCAN_CHANGES_TABLE") or DEFAULT_CHANGES_TABLE).strip(),
            scanner_cluster=scanner_cluster,
            workers=workers, insecure=insecure, ca_bundle=ca_bundle,
            timeout=timeout,
            dashboard_domain=(env.get("SCAN_DASHBOARD_DOMAIN") or "").strip(), dashboard_workspace=workspace,
            dashboard_folder=(env.get("SCAN_DASHBOARD_FOLDER") or DASHBOARD_FOLDER).strip(),
            audit_wait=audit_wait,
        )


def target_settings(env: Mapping[str, str], args: argparse.Namespace) -> list[Target]:
    """The clusters to scan: the targets file or SCAN_TARGETS, cut down by --only, each with the URL of its
    console when SCAN_CONSOLE_URIS gives one."""
    targets_file = args.targets_file or env.get("SCAN_TARGETS_FILE")
    if targets_file:
        targets = load_targets_file(targets_file)
    elif env.get("SCAN_TARGETS"):
        targets = parse_targets(env["SCAN_TARGETS"], env)
    else:
        raise ValueError("set SCAN_TARGETS (+ SCAN_TOKEN_<NAME>), SCAN_TARGETS_FILE or --targets-file")
    if args.only:
        if not args.print_only:
            # A run that writes the tables is what the next run compares with, and a cluster such a run
            # does not hold counts as taken off the list: its computes would come back as new, their
            # open_since lost.
            raise ValueError("--only needs --print: a run that writes the tables scans every target")
        wanted = {n.strip().lower() for n in args.only.split(",") if n.strip()}
        unknown = wanted - {t.name for t in targets}
        if unknown:
            raise ValueError(f"--only names unknown target(s): {', '.join(sorted(unknown))}")
        targets = [t for t in targets if t.name in wanted]
    consoles = parse_uri_map(env.get("SCAN_CONSOLE_URIS") or "", "SCAN_CONSOLE_URIS")
    unknown = set(consoles) - {t.name for t in targets}
    if unknown and not args.only:
        raise ValueError(f"SCAN_CONSOLE_URIS names unknown target(s): {', '.join(sorted(unknown))}")
    return [Target(t.name, t.uri, t.token, consoles.get(t.name, t.console_uri)) for t in targets]


def audit_wait_setting(env: Mapping[str, str]) -> float:
    """SCAN_AUDIT_WAIT_SECONDS: the seconds wait_for_audit waits before the job exits."""
    try:
        seconds = float(env.get("SCAN_AUDIT_WAIT_SECONDS") or DEFAULT_AUDIT_WAIT)
    except ValueError:
        raise ValueError("SCAN_AUDIT_WAIT_SECONDS must be a number of seconds") from None
    if not 0 <= seconds <= MAX_AUDIT_WAIT:
        raise ValueError(f"SCAN_AUDIT_WAIT_SECONDS must be 0..{MAX_AUDIT_WAIT}")
    return seconds


def timeout_setting(env: Mapping[str, str]) -> float:
    """SCAN_TIMEOUT: the seconds one request may take."""
    try:
        seconds = float(env.get("SCAN_TIMEOUT") or DEFAULT_TIMEOUT)
    except ValueError:
        seconds = 0
    if not 0 < seconds <= MAX_TIMEOUT:
        raise ValueError(f"SCAN_TIMEOUT must be a number of seconds, above 0 and at most {MAX_TIMEOUT}")
    return seconds


def email_settings(env: Mapping[str, str]) -> dict[str, Any]:
    """SCAN_EMAIL_TO, checked before the scan starts. {} when no mail is wanted."""
    to = [a.strip() for a in re.split(r"[,;\s]+", env.get("SCAN_EMAIL_TO") or "") if a.strip()]
    if not to:
        return {}
    bad = [a for a in to if not ADDRESS.fullmatch(a)]
    if bad:
        raise ValueError(f"SCAN_EMAIL_TO: not an email address: {', '.join(bad)}")
    return dict(email_to=to, smtp_password=env.get("SCAN_SMTP_PASSWORD") or "")


def teams_settings(env: Mapping[str, str]) -> dict[str, Any]:
    """SCAN_TEAMS_WEBHOOK, checked before the scan starts. {} when no post to Teams is wanted.
    The URL is a secret (whoever has it can post to the channel), so an error never repeats it."""
    url = (env.get("SCAN_TEAMS_WEBHOOK") or "").strip()
    if not url:
        return {}
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError("SCAN_TEAMS_WEBHOOK: not an https URL")
    return dict(teams_webhook=url)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--print", dest="print_only", action="store_true",
                   help="scan and print the findings; do not start Spark or write the tables")
    p.add_argument("--targets-file", help="CSV with name,uri,token rows (overrides SCAN_TARGETS*)")
    p.add_argument("--only", help="with --print: comma-separated target names to scan (default: all)")
    p.add_argument("--key", help="config key glob, e.g. spark.log.level (default: SCAN_KEY)")
    p.add_argument("--value", help="value glob, e.g. DEBUG; '' for any (default: SCAN_VALUE, else any)")
    p.add_argument("--database", help=f"database for the tables (default: SCAN_DATABASE or {DEFAULT_DATABASE})")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification")
    p.add_argument("--ca-bundle", help="CA file to verify TLS against")
    p.add_argument("--json", action="store_true", help="with --print: output findings as JSON lines")
    return p.parse_args(argv)


# -------
# Clients
# -------

ApiFactory = Callable[[Target], ApiClient]


def client_factory(settings: Settings, api_factory: ApiFactory | None = None) -> ApiFactory:
    """How the job makes the API client of a target: the caller's way (the tests), else from the settings."""
    return api_factory or (lambda t: ApiClient(t, timeout=settings.timeout, insecure=settings.insecure,
                                               ca_bundle=settings.ca_bundle))


def host_target(settings: Settings) -> Target | None:
    """The target that is the cluster the job runs in (SCAN_SOURCE_CLUSTER): the only API the job reaches its
    dashboards and the mail integration through. None when that cluster is not among the targets."""
    return next((t for t in settings.targets if t.name == settings.scanner_cluster.lower()), None)


# ---------------------
# Dashboard link list
# ---------------------
#
# The SQL Editor dashboard (deploy_dashboards.py) draws query results as plain text, so a clickable
# link to a compute can only be in a markdown text widget, whose content is part of the dashboard
# file. The job rewrites that widget after each run from the findings it just stored: the tables
# change only when the job runs, so the links are always as fresh as the numbers next to them.


def compute_url(cluster_uri: str, domain_id: str, compute_id: str) -> str:
    """Console page of a compute (IOMETE 3.19 and 4)."""
    return f"{cluster_uri.rstrip('/')}/domains/{domain_id}/computes/{compute_id}"


def md(value: object) -> str:
    """Text that is safe inside a markdown link label or list line."""
    return str(value or "").replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]").replace("|", "\\|")


def contact(f: Finding) -> str | None:
    """Who to talk to about a compute: who last changed it, else who created it."""
    return f.updated_by_email or f.updated_by or f.created_by_email or f.created_by or None


def is_running(status: object) -> bool:
    return str(status).upper() in RUNNING_COMPUTE


def link_rows(findings: list[Finding]) -> list[dict[str, str]]:
    """One row per affected compute page, running computes first. A compute seen through two targets is one row."""
    pages: dict[str, dict[str, Any]] = {}
    for f in findings:
        if f.scope != SCOPE_COMPUTE or not f.compute_id:
            continue
        link = compute_url(f.cluster_uri, f.domain_id, f.compute_id)
        page = pages.setdefault(link, {"link": link, "compute_name": f.compute_name, "domain_name": f.domain_name,
                                       "status": f.compute_status,
                                       "person": contact(f),
                                       "clusters": set()})
        page["clusters"].add(f.cluster)
    rows = [{**p, "clusters": ", ".join(sorted(p["clusters"]))} for p in pages.values()]
    return sorted(rows, key=lambda r: (not is_running(r["status"]), r["clusters"], r["domain_name"],
                                       r["compute_name"]))


def links_markdown(rows: list[dict[str, Any]], scan: str = "") -> str:
    """The clickable list of the dashboard: a link per compute page, then domain, clusters, status, person."""
    lines = ["**Computes to fix**" + (f" · scan of {scan}" if scan else ""), ""]
    if not rows:
        return "\n".join(lines + ["Nothing to fix: the latest scan found no compute with the setting."])
    for r in rows:
        status = str(r.get("status") or "?")
        shown_status = f"**{md(status)}**" if is_running(status) else md(status)
        lines.append(f"- [{md(r.get('compute_name'))}]({r.get('link')}) · {md(r.get('domain_name'))} · "
                     f"{md(r.get('clusters'))} · {shown_status} · {md(r.get('person') or '(unknown)')}")
    return "\n".join(lines)


class Workspace:
    """A SQL Editor workspace of one domain, through the calls the console itself makes."""

    def __init__(self, api: ApiClient, domain: str, workspace_id: str):
        self.api, self.domain, self.ws = api, domain, workspace_id
        self.base = f"/api/v2/domains/{urllib.parse.quote(domain)}/sql"
        self.q = f"workspaceId={workspace_id}&test_workspace=true"

    def root(self) -> dict[str, Any]:
        tree = self.api.get(f"{self.base}/folders?{self.q}")
        return tree[0] if isinstance(tree, list) else tree

    def folder(self, path: str) -> dict[str, Any]:
        return self.api.get(f"{self.base}/folders/{path}?{self.q}")

    def find_folder(self, name: str) -> dict[str, Any] | None:
        for f in self.root().get("folders") or []:
            if f.get("name") == name:
                return self.folder(f["path"])
        return None

    def ensure_folder(self, name: str) -> dict[str, Any]:
        found = self.find_folder(name)
        if found:
            return found
        root = self.root()
        self.api.post(f"{self.base}/folders/{root['path']}",
                      {"name": name, "parentFolderPath": root["path"], "workspaceId": self.ws})
        found = self.find_folder(name)
        if not found:
            raise RuntimeError(f"folder {name} was not created in workspace {self.ws}")
        return found

    @staticmethod
    def files_named(folder: dict[str, Any], name: str) -> list[dict[str, Any]]:
        """The folder's files of that name. A workspace does not keep names unique, so there can be several."""
        return [w for w in folder.get("worksheets") or [] if w.get("name") == name]

    def remove_file(self, file: dict[str, Any]) -> None:
        self.api.request("DELETE", f"{self.base}/worksheets/{file['path']}?force=true&{self.q}")

    def read(self, folder: dict[str, Any], name: str) -> str | None:
        for w in self.files_named(folder, name):
            return str((self.api.get(f"{self.base}/worksheets/{w['path']}?{self.q}") or {}).get("content") or "")
        return None

    def save(self, folder: dict[str, Any], name: str, content: str) -> str:
        """Create the file, or replace the one with the same name. Returns 'created' or 'replaced'.

        A file in the Shared workspace cannot be edited in place ("Cannot update the contents of shared
        workspaces"), so an existing file is deleted and created again under the same name."""
        action = "created"
        for w in self.files_named(folder, name):
            try:
                self.api.put(f"{self.base}/worksheets/{w['path']}/content?{self.q}",
                             {"content": content, "workspaceId": self.ws})
                return "replaced"
            except ApiError as exc:
                if exc.status != 403:
                    raise
            self.remove_file(w)
            action = "replaced"
        self.api.post(f"{self.base}/worksheets",
                      {"name": name, "folderPath": folder["path"], "workspaceId": self.ws, "content": content})
        return action

    def delete(self, folder: dict[str, Any], name: str) -> bool:
        for w in self.files_named(folder, name):
            self.remove_file(w)
            return True
        return False


class DashboardNotFound(RuntimeError):
    """The dashboard file is not where it is said to be."""


def refresh_dashboard_links(settings: Settings, run: Run, api_factory: ApiFactory | None = None,
                            place: Place | None = None) -> int:
    """Rewrite the link list of an installed dashboard from this run. Returns the number of links.

    place is (domain, workspace, folder); without it, where SCAN_DASHBOARD_* say.
    Raises RuntimeError when it cannot: the caller reports it, because a stale list is worse than none."""
    domain, workspace, folder_name = place or (settings.dashboard_domain, settings.dashboard_workspace,
                                               settings.dashboard_folder)
    host = host_target(settings)
    if host is None:
        raise RuntimeError(f"SCAN_SOURCE_CLUSTER '{settings.scanner_cluster}' is not one of the targets, "
                           f"so there is no API to reach the dashboard through")
    if workspace not in WORKSPACES:
        raise RuntimeError(f"dashboard in domain {domain}: unknown workspace '{workspace}'")
    where = f"{workspace}/{folder_name}/{DASHBOARD_FILE} of domain {domain} in {host.name}"
    try:
        ws = Workspace(client_factory(settings, api_factory)(host), domain, WORKSPACES[workspace])
        folder = ws.find_folder(folder_name)
        content, file_name = None, DASHBOARD_FILE
        for name in (DASHBOARD_FILE, *FORMER_DASHBOARD_FILES) if folder else ():
            content = ws.read(folder, name)
            if content is not None:
                file_name = name
                break
        if content is None:
            raise DashboardNotFound(f"dashboard {where} not found; install it with deploy_dashboards.py")
        doc = json.loads(content)
        panels = [w for w in (doc.get("widgets") or {}).values()
                  if isinstance(w, dict) and w.get("widgetType") == "text" and w.get("name") == LINKS_WIDGET]
        if not panels:
            raise RuntimeError(f"dashboard {where} has no '{LINKS_WIDGET}' panel; reinstall it with "
                               f"deploy_dashboards.py")
        rows = link_rows(run.findings)
        updated_at = now().isoformat(timespec="milliseconds").replace("+00:00", "Z")
        for w in panels:
            w["description"] = links_markdown(rows, run.started_at.strftime("%Y-%m-%d %H:%M"))
            w["updatedAt"] = updated_at
        ws.save(folder, file_name, json.dumps(doc, indent=2))
    except ApiError as exc:
        raise RuntimeError(f"dashboard {where}: {error_detail(exc)}") from None
    except ValueError as exc:
        raise RuntimeError(f"dashboard {where} is not valid JSON: {exc}") from None
    return len(rows)


# -----------------------------
# Report mail and changes table
# -----------------------------
#
# Every run is compared with the last one, and the result answers four questions: what is worse, what is
# better, what is the same (still not resolved), and what is new in the sense that there is nothing to
# compare it with. Every affected compute and every target cluster gets exactly one of these answers, as
# a row of the changes table (CHANGE_COLUMNS). With SCAN_EMAIL_TO the same rows are mailed as a report.
#
# The next run compares with the open rows of this one, so the table is also the memory of the
# comparison: a compute stays open until a run reads its domain and does not find it there. That one rule
# covers a cluster that is unreachable, a scan that breaks off half way and a domain the token may not
# read: what could not be looked at is carried over as "not rechecked", never reported as resolved, and
# not reported as new again when it can be read later.


@dataclass
class Comparison:
    """This run against the last one, as rows of the changes table."""
    rows: list[dict[str, Any]] = field(default_factory=list)
    previous_at: datetime | None = None     # start of the run compared with; None: there is none, a first run


def compute_key(f: Finding) -> tuple[str, str, str]:
    return f.cluster, f.domain_id, f.compute_id or ""


def plural(n: int, one: str, many: str | None = None) -> str:
    return f"{n} {one if n == 1 else many or one + 's'}"


def coverage(r: TargetResult) -> str:
    """Why a cluster is not covered, in the words of the dashboard's coverage table."""
    if (r.error or "").startswith("no response"):
        return "unreachable"
    return "not scanned" if not r.domains_scanned else "incomplete"


def brief(error: str | None) -> str:
    """An error without the server's response body, which can be long and can name people and tokens."""
    full = error or ""
    answered = re.match(r".*?HTTP \d{3}", full)
    return answered.group(0) if answered else full.split("{", 1)[0].rstrip(" :")[:200]


def error_text(detail: str | None) -> str:
    """An error as the mail shows it: the server's own message, on one line and out of its JSON wrapping."""
    line = " ".join((detail or "").split())
    start = line.find("{")
    if start >= 0:
        try:
            body = json.loads(line[start:])
        except ValueError:      # cut off, or not JSON at all: as it is
            return line
        message = (body.get("errorMessage") or body.get("message") or body.get("error")) if isinstance(body, dict) \
            else None
        if message:
            return line[:start] + " ".join(str(message).split())
    return line


def open_count(run: Run, comparison: Comparison | None) -> int:
    """What is open after this run: computes that have the setting, computes that were open and could not be
    looked at again, and clusters that were not scanned completely. The report is mailed only when this is
    not zero."""
    if comparison is None:
        return len(link_rows(run.findings)) + sum(1 for r in run.targets if r.status != TARGET_OK)
    return sum(1 for r in comparison.rows if r["is_open"])


def reason(r: TargetResult) -> str:
    """Why a cluster was not scanned completely, in a few words. The runs table has the full text."""
    if r.problems:
        return f"{plural(len(r.problems), 'resource')} not readable, the first: {brief(r.problems[0])}"
    return brief(r.error)


def cluster_state(r: TargetResult) -> str:
    """How much of a cluster this run read: "scanned completely", "unreachable", "incomplete (3 domains, ...)"."""
    if r.status == TARGET_OK:
        return "scanned completely"
    read = f" ({plural(r.domains_scanned, 'domain')}, {plural(r.computes_scanned, 'compute')} read)"
    return coverage(r) + (read if r.domains_scanned else "")


def compare(run: Run, previous: list[dict[str, Any]]) -> Comparison:
    """previous: the rows the last run wrote to the changes table (IcebergWriter.previous_changes)."""
    targets = {r.name: r for r in run.targets}
    before = [p for p in previous if p["cluster"] in targets]     # a cluster taken off the list is forgotten
    clusters_before = {p["cluster"]: p for p in before if p["scope"] == SCOPE_CLUSTER}
    open_before = {(p["cluster"], p["domain_id"], p["compute_id"] or ""): p for p in before
                   if p["scope"] == SCOPE_COMPUTE and p["is_open"]}
    at = run.started_at
    base = dict.fromkeys((name for name, _, _ in CHANGE_COLUMNS), None)
    base.update(run_id=run.run_id, scanned_at=at, compared_run_id=previous[0]["run_id"] if previous else None)
    rows: list[dict[str, Any]] = []

    for name, r in sorted(targets.items()):
        was, complete = clusters_before.get(name), r.status == TARGET_OK
        if was is None:
            change = NEW
        elif complete:
            change = BETTER if was["is_open"] else SAME
        else:
            change = SAME if was["is_open"] else WORSE
        rows.append({**base, "scope": SCOPE_CLUSTER, "change": change, "is_open": not complete,
                     "detail": cluster_state(r) + (f": {reason(r)}" if r.error and not complete else ""),
                     "open_since": None if complete else (was["open_since"] if was and was["is_open"] else at),
                     "last_seen": at if complete or r.domains_scanned else (was["last_seen"] if was else None),
                     "cluster": name, "cluster_uri": r.uri})

    def known(cluster: str) -> bool:
        """Has an earlier run read this cluster? If not, there is nothing to compare its computes with."""
        was = clusters_before.get(cluster)
        return was is not None and was["last_seen"] is not None

    def looked_at(p: dict[str, Any]) -> bool:
        """Did this run read the compute's domain? Only then does a missing compute mean it is fixed or gone."""
        unread = targets[p["cluster"]].unread
        return unread is not None and p["domain_id"] not in unread

    current = {compute_key(f): f for f in run.findings if f.scope == SCOPE_COMPUTE and f.compute_id}
    for key, f in current.items():
        was = open_before.get(key)
        if was is None:
            change, detail = (WORSE, "has the setting now") if known(f.cluster) else (NEW, None)
        elif is_running(f.compute_status) and not is_running(was["compute_status"]):
            change, detail = WORSE, STARTED    # harmless while it was off; now it logs
        elif is_running(was["compute_status"]) and not is_running(f.compute_status):
            change, detail = SAME, STOPPED     # not a fix: the setting is still there
        else:
            change, detail = SAME, None
        rows.append({**base, "scope": SCOPE_COMPUTE, "change": change, "detail": detail, "is_open": True,
                     "open_since": was["open_since"] if was else at, "last_seen": at, "cluster": f.cluster,
                     "cluster_uri": f.cluster_uri, "domain_id": f.domain_id, "domain_name": f.domain_name,
                     "compute_id": f.compute_id, "compute_name": f.compute_name, "compute_status": f.compute_status,
                     "contact": contact(f)})
    for key, was in open_before.items():
        if key not in current:
            gone = looked_at(was)
            rows.append({**was, **{k: base[k] for k in ("run_id", "scanned_at", "compared_run_id")},
                         "change": BETTER if gone else SAME, "is_open": not gone,
                         "detail": "the setting is gone or the compute was deleted" if gone else NOT_RECHECKED})
    return Comparison(rows, previous[0]["scanned_at"] if previous else None)


MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")   # not the locale's


def day(at: datetime) -> str:
    return f"{MONTHS[at.month - 1]} {at.day}"


def stamp(at: datetime | None) -> str:
    return f"{day(at)}, {at:%H:%M} UTC" if at else "?"


def status_word(status: object) -> str:
    """A compute's status as the mail says it: Running, Stopped, ..."""
    word = str(status or "").upper()
    return "Running" if word == "ACTIVE" else word.capitalize() or "Status unknown"


def email_report(run: Run, comparison: Comparison | None, notes: list[str],
                 limit: int = EMAIL_LIST_LIMIT) -> dict[str, Any]:
    """What the mail says, independent of text or HTML. It is laid out like a dashboard card:

    title and run status, the numbers (new, fixed, still open, running), one table of computes with a status
    each, and a box per cluster that was not scanned completely. The four numbers are the four questions of
    the comparison: "new" is what is worse than the last run or has no last run, "fixed" what is better,
    "still open" what is the same."""
    what = f"{run.config_key}={run.config_value}" if run.config_value else run.config_key
    affected = link_rows(run.findings)
    targets = {r.name: r for r in run.targets}
    at = run.started_at
    previous_at = comparison.previous_at if comparison is not None else None
    labels = {"new": "New", "fixed": "Fixed", "open": "Open"}
    order = ("new", "fixed", "open", "info")

    def row(kind: str, badge: str, link: str, compute: Any, domain: Any, cluster: Any, person: Any, state: str,
            running: bool = False, unchecked: bool = False) -> dict[str, Any]:
        return {"kind": kind, "badge": badge, "link": link, "compute_name": compute, "domain_name": domain,
                "cluster": cluster, "person": person, "state": state, "running": running, "unchecked": unchecked}

    def box(kind: str, title: str, tag: str = "", lines: list[str] | None = None) -> dict[str, Any]:
        return {"kind": kind, "title": title, "tag": tag, "lines": [x for x in lines or [] if x]}

    def read(r: TargetResult) -> str:
        return f"{plural(r.computes_scanned, 'compute')} read in {plural(r.domains_scanned, 'domain')}"

    def not_covered(r: TargetResult, kind: str, tag: str = "") -> dict[str, Any]:
        """The box of a cluster that was not scanned completely: how much was read, and the errors as the
        cluster gave them, one line per resource that could not be read."""
        title = {"unreachable": "Unreachable", "not scanned": "Not scanned"}.get(coverage(r), "Scan incomplete")
        if r.problems:
            lines = [f"{plural(len(r.problems), 'resource')} unreadable" + (SEP + read(r) if r.domains_scanned else ""),
                     *(error_text(x) for x in r.problems[:limit])]
            if len(r.problems) > limit:
                lines.append(f"and {len(r.problems) - limit} more, see targets[].error in the runs table")
        else:
            lines = [error_text(r.error), read(r) if r.domains_scanned else ""]
        return box(kind, f"{title}{SEP}{r.name}", tag, lines)

    rows, boxes = [], []
    if comparison is None:      # no verdicts: what this run found, as it is
        rows = [row("open", labels["open"], r["link"], r["compute_name"], r["domain_name"], r["clusters"], r["person"],
                    status_word(r["status"]), is_running(r["status"])) for r in affected]
        boxes = [not_covered(r, "open") for r in run.targets if r.status != TARGET_OK]
    for c in comparison.rows if comparison is not None else []:
        change = c["change"]
        if c["scope"] == SCOPE_CLUSTER:
            r = targets[c["cluster"]]
            if c["is_open"] and change == SAME:
                boxes.append(not_covered(r, "open", f"open since {day(c['open_since'])}"))
            elif c["is_open"]:
                boxes.append(not_covered(r, "new", "it was scanned completely in the last run" if change == WORSE
                                         else "first scan" if previous_at else ""))
            elif change == BETTER:
                boxes.append(box("fixed", f"Scanned completely now{SEP}{r.name}"))
            elif change == NEW and previous_at:
                boxes.append(box("info", f"First scan{SEP}{r.name}", lines=[read(r)]))
            continue
        kind = "fixed" if change == BETTER else "open" if change == SAME else "new"
        unchecked = c["detail"] == NOT_RECHECKED
        running = is_running(c["compute_status"]) and kind != "fixed" and not unchecked
        state = []
        if kind != "fixed":
            state = ["Not rechecked" if unchecked else "Stopped since the last run" if c["detail"] == STOPPED
                     else status_word(c["compute_status"])]
            if c["open_since"] and c["open_since"] < at:
                state.append(f"open since {day(c['open_since'])}")
        rows.append(row(kind, "Started" if c["detail"] == STARTED else labels[kind],
                        compute_url(c["cluster_uri"], c["domain_id"], c["compute_id"]), c["compute_name"],
                        c["domain_name"], c["cluster"], c["contact"], SEP.join(state), running, unchecked))
    rows.sort(key=lambda r: (order.index(r["kind"]), r["unchecked"], not r["running"], str(r["cluster"]),
                             str(r["domain_name"]), str(r["compute_name"])))
    boxes.sort(key=lambda b: order.index(b["kind"]))

    def count(kind: str) -> int:
        return sum(1 for x in rows + boxes if x["kind"] == kind)

    running_now = sum(1 for r in affected if is_running(r["status"]))
    if comparison is None:
        tiles = [(len(affected), "With the setting", "open"), (running_now, "Running", "running")]
    else:
        tiles = [(count("new"), "New", "new"), (count("fixed"), "Fixed", "fixed"),
                 (count("open"), "Still open", "open"), (running_now, "Running", "running")]

    listed, more = [], []
    for kind in order:      # a long list is cut per status, so that no status pushes another out of the mail
        of_kind = [r for r in rows if r["kind"] == kind]
        listed += of_kind[:limit]
        if len(of_kind) > limit:
            more.append(f"and {len(of_kind) - limit} more {labels[kind].lower()}, see the dashboard")

    alerts = []
    if run.error:
        alerts.append(f"The scan stopped: {error_text(run.error)}")
    elif run.status == FAILED:
        alerts.append("No cluster could be read.")
    if comparison is None:
        alerts.append("No comparison with the last run is available for this run.")
    alerts += notes
    if rows:
        empty = ""
    elif run.status == FAILED:
        empty = "Nothing is known about the computes from this run."
    else:
        empty = f"No compute with {what}" + (" in what the scan could read." if run.targets_failed else ".")

    if comparison is None:
        versus = ""
    elif previous_at is None:
        versus = "first run"
    else:
        versus = f"vs {previous_at:%H:%M}" if previous_at.date() == at.date() else \
            f"vs {day(previous_at)}, {previous_at:%H:%M}"
    return {"subject": run.title, "title": run.title, "status": run.status, "what": what, "when": stamp(at),
            "versus": versus, "alerts": alerts, "tiles": tiles, "rows": listed, "more": more, "empty": empty,
            "boxes": boxes, "summary": SEP.join(f"{value} {label.lower()}" for value, label, _ in tiles),
            "footer": f"{plural(run.targets_total, 'cluster')}{SEP}{plural(run.computes_scanned, 'compute')}{SEP}"
                      f"{plural(run.domains_scanned, 'domain')} scanned"}


def email_text(report: dict[str, Any]) -> str:
    lines = [f"{report['title']}{SEP}{report['status']}",
             SEP.join(x for x in (report["what"], report["when"], report["versus"]) if x), "", report["summary"]]
    if report["alerts"]:
        lines += ["", *(f"! {a}" for a in report["alerts"])]
    lines.append("")
    indent = " " * 9
    for r in report["rows"]:
        lines.append(f"{r['badge'].upper():<8} " + SEP.join(str(x) for x in (
            r["compute_name"], r["domain_name"], r["cluster"], r["person"] or "(unknown)")))
        lines += [indent + x for x in (r["state"], r["link"]) if x]
    lines += [indent + m for m in report["more"]]
    if report["empty"]:
        lines.append(report["empty"])
    for b in report["boxes"]:
        mark = "!" if b["kind"] in ("new", "open") else "-"
        lines += ["", f"{mark} {b['title']}" + (f" ({b['tag']})" if b["tag"] else ""), *(f"  {x}" for x in b["lines"])]
    return "\n".join(lines + ["", report["footer"]]) + "\n"


def email_html(report: dict[str, Any]) -> str:
    """The same report as a card for mail clients that show HTML: inline styles only, tables for layout."""
    e = html.escape
    grey, rule, blue = "#6b7280", "#e5e7eb", "#1d4ed8"
    tone = {"new": ("#dc2626", "#fdecec"), "fixed": ("#15803d", "#e8f8ee"), "open": ("#c2410c", "#fff1e0"),
            "running": ("#dc2626", "#fdecec"), "info": ("#374151", "#f3f4f6"), "warn": ("#92400e", "#fef3c7")}
    icon = {"new": '<span style="color:#dc2626">&#9650;</span>', "fixed": "&#9989;", "open": "&#9203;",
            "running": "&#9654;&#65038;", "info": "", "warn": "&#9888;&#65038;"}
    run_tone = {SUCCEEDED: "fixed", PARTIAL: "warn"}.get(report["status"], "new")
    run_icon = {"fixed": "&#10003;", "warn": icon["warn"], "new": "&#10005;"}[run_tone]

    def pill(kind: str, label: str, mark: str, size: int = 12) -> str:
        colour, back = tone[kind]
        return (f'<span style="display:inline-block;padding:3px 10px;border-radius:999px;background:{back};'
                f'color:{colour};font-size:{size}px;font-weight:bold;white-space:nowrap">{mark} {e(label)}</span>')

    def callout(kind: str, title: str, tag: str = "", lines: list[str] | None = None) -> str:
        edge, back, ink = {"new": ("#dc2626", "#fdecec", "#7f1d1d"), "fixed": ("#16a34a", "#e8f8ee", "#14532d"),
                           "warn": ("#f59e0b", "#fff8e6", "#78350f"), "info": ("#9ca3af", "#f3f4f6", "#374151")}[kind]
        body = f"<b>{icon[kind]} {e(title)}</b>" + (f' &nbsp;<span style="color:{tone[kind][0]}">({e(tag)})</span>'
                                                    if tag else "")
        body += "".join(f"<br>{e(x)}" for x in lines or [])
        return (f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin-top:14px"><tr>'
                f'<td style="background:{back};border-left:4px solid {edge};border-radius:6px;padding:10px 14px;'
                f'font-size:13px;line-height:1.5;color:{ink}">{body}</td></tr></table>')

    def owner(person: Any) -> str:
        name = str(person or "")
        if not name:
            return f'<span style="color:{grey}">(unknown)</span>'
        if not LINK_ADDRESS.fullmatch(name):
            return e(name)
        return (f'<a href="mailto:{e(name, quote=True)}" style="color:{blue};text-decoration:none">'
                f'{e(name.split("@")[0])}</a>')

    chip = (f'<span style="font-family:Menlo,Consolas,monospace;font-size:12px;background:#f3f4f6;color:#111827;'
            f'border-radius:4px;padding:2px 6px">{e(report["what"])}</span>')
    under = " &nbsp;&middot;&nbsp; ".join([chip, *(e(x) for x in (report["when"], report["versus"]) if x)])
    out = [
        # what a mail client shows next to the subject in its list, since the subject is always the same
        f'<div style="display:none;max-height:0;overflow:hidden;opacity:0;color:transparent">'
        f'{e(report["status"] + SEP + report["summary"])}</div>',
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f6f7f9"><tr>'
        '<td align="center" style="padding:24px 12px">',
        f'<table role="presentation" width="640" cellpadding="0" cellspacing="0" style="width:100%;max-width:640px;'
        f'background:#ffffff;border:1px solid {rule};border-radius:12px;text-align:left;color:#111827;font-size:14px;'
        f'line-height:1.4;font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif"><tr>'
        f'<td style="padding:24px">',
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr><td style="vertical-align:top">'
        f'<div style="font-size:20px;font-weight:bold">{e(report["title"])}</div>'
        f'<div style="font-size:13px;color:{grey};margin-top:8px">{under}</div></td>'
        f'<td align="right" style="vertical-align:top">{pill(run_tone, report["status"], run_icon, 13)}</td></tr></table>']
    out += [callout("new" if report["status"] == FAILED else "warn", a) for a in report["alerts"]]

    out.append('<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin-top:18px"><tr>')
    for value, label, kind in report["tiles"]:
        colour, back = tone[kind] if value else (grey, "#f3f4f6")
        out.append(f'<td width="{100 // len(report["tiles"])}%" align="center" style="background:{back};'
                   f'border-left:3px solid #ffffff;border-right:3px solid #ffffff;border-radius:10px;padding:14px 6px">'
                   f'<div style="font-size:26px;font-weight:bold;line-height:1.1;color:{colour}">{value}</div>'
                   f'<div style="font-size:12px;color:#4b5563;margin-top:4px">{icon[kind]} {e(label)}</div></td>')
    out.append("</tr></table>")

    head = (f"padding:8px 10px 8px 0;border-top:1px solid {rule};border-bottom:1px solid {rule};font-size:11px;"
            f"letter-spacing:.06em;color:{grey};font-weight:normal;text-transform:uppercase")
    cell = "padding:12px 10px 12px 0;border-bottom:1px solid #eef0f2;vertical-align:top"
    small = "font-size:12px;margin-top:2px"
    out.append('<table width="100%" cellpadding="0" cellspacing="0" style="margin-top:20px;font-size:13px"><tr>'
               + "".join(f'<th align="left" width="{width}" style="{head}">{h}</th>' for h, width in (
                   ("Status", "17%"), ("Compute", "38%"), ("Domain &middot; Cluster", "27%"), ("Owner", "18%")))
               + "</tr>")
    for r in report["rows"]:
        current, _, since = r["state"].partition(SEP)
        if r["running"]:    # the only state in which the setting is in effect: red, and first in its group
            current = f'<span style="color:#dc2626;font-weight:bold">{icon["running"]} {e(current)}</span>'
        else:
            current = ("" if r["unchecked"] else "&#9632; ") + e(current)
        state = f'<div style="{small};color:{grey}">{current}{SEP + e(since) if since else ""}</div>' \
            if r["state"] else ""
        cells = [pill(r["kind"], r["badge"], icon[r["kind"]]),
                 f'<a href="{e(str(r["link"]), quote=True)}" style="color:{blue};font-weight:bold;'
                 f'text-decoration:none">{e(str(r["compute_name"]))}</a>{state}',
                 f'{e(str(r["domain_name"]))}<div style="{small};color:{grey}">{e(str(r["cluster"]))}</div>',
                 owner(r["person"])]
        out.append("<tr>" + "".join(f'<td style="{cell}">{c}</td>' for c in cells) + "</tr>")
    out += [f'<tr><td colspan="4" style="{cell};color:{grey}">{e(x)}</td></tr>' for x in report["more"]]
    if report["empty"]:
        clean = report["status"] == SUCCEEDED
        out.append(f'<tr><td colspan="4" style="{cell};color:{tone["fixed"][0] if clean else grey}">'
                   f'{icon["fixed"] + " " if clean else ""}{e(report["empty"])}</td></tr>')
    out.append("</table>")

    out += [callout("warn" if b["kind"] == "open" else b["kind"], b["title"], b["tag"], b["lines"])
            for b in report["boxes"]]
    out.append(f'<div style="margin-top:16px;font-size:12px;color:#9ca3af">{e(report["footer"])}</div>')
    out.append("</td></tr></table></td></tr></table>")
    return "\n".join(out)


@dataclass
class MailServer:
    """IOMETE's mail integration of the job's own cluster: where the report is sent through, and as whom."""
    host: str
    port: int
    security: str                                   # STARTTLS, SSL or NONE
    sender: str                                     # "Name <address>"
    user: str = ""                                  # empty: the server takes mail without a login
    password: str = field(default="", repr=False)


def mail_integration(settings: Settings, api_factory: ApiFactory | None = None) -> MailServer:
    """The mail server IOMETE itself sends through, from the API of the job's own cluster.

    Raises RuntimeError when there is none, or when it requires a login and SCAN_SMTP_PASSWORD is not set:
    the API returns everything but the password."""
    host = host_target(settings)
    if host is None:
        raise RuntimeError(f"SCAN_SOURCE_CLUSTER '{settings.scanner_cluster}' is not one of the targets, "
                           f"so there is no API to read the mail integration from")
    try:
        config = client_factory(settings, api_factory)(host).get(MAIL_INTEGRATION) or {}
    except ApiError as exc:
        if exc.status == 404:
            raise RuntimeError(f"{host.name} has no mail integration; an administrator sets one up under "
                               f"Admin Console -> Email Config") from None
        raise RuntimeError(f"mail integration of {host.name}: {error_detail(exc)}") from None
    security = str(config.get("security") or "STARTTLS").upper()
    address = str(config.get("defaultSenderEmail") or "")
    if not config.get("host") or not address or security not in SMTP_PORTS:
        raise RuntimeError(f"the mail integration of {host.name} is incomplete (host, sender or security)")
    user = str(config.get("username") or "") if config.get("authRequired") else ""
    if user and not settings.smtp_password:
        raise RuntimeError(f"the mail integration of {host.name} requires a login and IOMETE does not hand out its "
                           f"password; store it as the domain secret SCAN_SMTP_PASSWORD of the job's domain")
    return MailServer(host=str(config["host"]), port=int(config.get("port") or SMTP_PORTS[security]), security=security,
                      sender=formataddr((str(config.get("defaultSenderName") or ""), address)), user=user,
                      password=settings.smtp_password if user else "")


def build_email(recipients: list[str], sender: str, run: Run, comparison: Comparison | None,
                notes: list[str] | None = None) -> EmailMessage:
    report = email_report(run, comparison, notes or [])
    message = EmailMessage()
    message["Subject"] = report["subject"]
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message["Date"] = format_datetime(run.ended_at or now())
    message["Message-ID"] = make_msgid(idstring=run.run_id, domain="spark-config-scan.invalid")
    message.set_content(email_text(report))
    message.add_alternative(email_html(report), subtype="html")
    return message


def send_email(settings: Settings, server: MailServer, message: EmailMessage, retries: int = 2,
               retry_delay: float = 5) -> None:
    """Hand the message to the mail server. Raises when the server did not take it for every recipient.

    Only a failure to connect is retried: once the server has answered, a second attempt could send twice."""
    context = tls_context(settings.insecure, settings.ca_bundle)
    for attempt in range(retries + 1):
        try:
            if server.security == "SSL":
                smtp = smtplib.SMTP_SSL(server.host, server.port, timeout=settings.timeout, context=context)
            else:
                smtp = smtplib.SMTP(server.host, server.port, timeout=settings.timeout)
            break
        except OSError as exc:  # network and TLS errors, and smtplib's own, which are OSErrors too
            answered = isinstance(exc, smtplib.SMTPResponseException) and not isinstance(exc, smtplib.SMTPConnectError)
            if answered or attempt == retries:
                raise
            log.warning("mail server %s:%d: %s; retry %d/%d in %gs", server.host, server.port, exc, attempt + 1,
                        retries, retry_delay)
            time.sleep(retry_delay)
    with smtp:
        if server.security == "STARTTLS":
            smtp.starttls(context=context)
        if server.user:
            smtp.login(server.user, server.password)
        refused = smtp.send_message(message)
    if refused:
        raise RuntimeError(f"the mail server refused {', '.join(sorted(refused))}")


# ---------------
# Report in Teams
# ---------------
#
# The same report as the mail, posted to a Teams channel as an Adaptive Card. It is built from the structure
# email_report returns, like the two parts of the mail, so the three cannot say different things. The
# channel is reached through a webhook of the Workflows app ("when a Teams webhook request is received"):
# one https POST, no login. That makes the URL itself the secret.


def teams_md(value: object) -> str:
    """Text that Teams shows as it is: a card's text is Markdown, and a name must not turn into formatting."""
    return re.sub(r"([\\*_\[\]`~])", r"\\\1", " ".join(str(value if value is not None else "").split()))


def teams_card(report: dict[str, Any]) -> dict[str, Any]:
    """The report as an Adaptive Card (schema 1.5, which has tables): title and status, the numbers, the
    computes, a box per cluster that was not scanned completely, the totals."""
    t = teams_md
    tone = {"new": "Attention", "fixed": "Good", "open": "Warning", "running": "Attention", "info": "Default"}
    style = {"new": "attention", "fixed": "good", "open": "warning", "running": "attention", "info": "emphasis"}
    icon = {"new": "\U0001f53a", "fixed": "\u2705", "open": "\u23f3", "running": "\u25b6\ufe0f", "info": ""}

    def block(value: str, **more: Any) -> dict[str, Any]:
        return {"type": "TextBlock", "text": value, "wrap": True, **more}

    def cell(*items: dict[str, Any]) -> dict[str, Any]:
        return {"type": "TableCell", "items": list(items)}

    run_tone = {SUCCEEDED: "Good", PARTIAL: "Warning"}.get(report["status"], "Attention")
    under = SEP.join(x for x in (f"**{t(report['what'])}**", t(report["when"]), t(report["versus"])) if x)
    body: list[dict[str, Any]] = [
        {"type": "ColumnSet", "columns": [
            {"type": "Column", "width": "stretch", "items": [block(t(report["title"]), size="Large", weight="Bolder")]},
            {"type": "Column", "width": "auto", "items": [block(t(report["status"]), weight="Bolder", color=run_tone)]}]},
        block(under, isSubtle=True, spacing="None")]
    failed = report["status"] == FAILED
    body += [{"type": "Container", "style": "attention" if failed else "warning",
              "items": [block(f"\u26a0\ufe0f {t(a)}", weight="Bolder")]} for a in report["alerts"]]

    body.append({"type": "ColumnSet", "spacing": "Medium", "columns": [
        {"type": "Column", "width": "stretch", "style": style[kind] if value else "emphasis", "items": [
            block(str(value), size="ExtraLarge", weight="Bolder", horizontalAlignment="Center",
                 color=tone[kind] if value else "Default", isSubtle=not value),
            block(f"{icon[kind]} {t(label)}", size="Small", horizontalAlignment="Center", spacing="None")]}
        for value, label, kind in report["tiles"]]})

    rows = [{"type": "TableRow", "style": "emphasis", "cells": [
        cell(block(h, weight="Bolder", size="Small")) for h in ("Status", "Compute", f"Domain{SEP}Cluster", "Owner")]}]
    for r in report["rows"]:
        state = []
        if r["state"]:
            mark = "\u25b6\ufe0f " if r["running"] else ""
            state = [block(mark + t(r["state"]), size="Small", spacing="None", isSubtle=not r["running"],
                          color="Attention" if r["running"] else "Default")]
        person = str(r["person"] or "")
        if LINK_ADDRESS.fullmatch(person):
            owner = f"[{t(person.split('@')[0])}](mailto:{person})"
        else:
            owner = t(person) or "(unknown)"
        rows.append({"type": "TableRow", "cells": [
            cell(block(f"{icon[r['kind']]} {t(r['badge'])}", weight="Bolder", color=tone[r["kind"]])),
            cell(block(f"[{t(r['compute_name'])}]({r['link']})", weight="Bolder"), *state),
            cell(block(t(r["domain_name"])), block(t(r["cluster"]), size="Small", spacing="None", isSubtle=True)),
            cell(block(owner))]})
    if report["rows"]:
        # The first row is the header by default. The property that says so is left out: Microsoft's schemas
        # spell it two ways (firstRowAsHeader, firstRowAsHeaders) and a validator complains about either.
        body.append({"type": "Table", "spacing": "Medium", "showGridLines": False,
                     "columns": [{"width": 3}, {"width": 6}, {"width": 4}, {"width": 3}], "rows": rows})
    body += [block(t(x), isSubtle=True, spacing="Small") for x in report["more"]]
    if report["empty"]:
        clean = report["status"] == SUCCEEDED
        body.append(block(("\u2705 " if clean else "") + t(report["empty"]), spacing="Medium",
                         color="Good" if clean else "Default", isSubtle=not clean))

    for b in report["boxes"]:
        mark = {"new": "\U0001f53a ", "open": "\u26a0\ufe0f ", "fixed": "\u2705 "}.get(b["kind"], "")
        head = f"{mark}**{t(b['title'])}**" + (f" ({t(b['tag'])})" if b["tag"] else "")
        body.append({"type": "Container", "style": style[b["kind"]], "spacing": "Medium", "items": [
            block(head), *(block(t(x), size="Small", spacing="None") for x in b["lines"])]})
    body.append(block(t(report["footer"]), size="Small", isSubtle=True, spacing="Medium"))
    return {"type": "AdaptiveCard", "$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "version": "1.5",
            "msteams": {"width": "Full"}, "body": body}


def teams_message(run: Run, comparison: Comparison | None, notes: list[str] | None = None) -> dict[str, Any]:
    """What is posted to the webhook: the card, with its lists cut until the post is small enough for Teams.
    A list that is cut says how many more there are, as in the mail."""
    def message_of(report: dict[str, Any]) -> dict[str, Any]:
        return {"type": "message", "summary": f"{report['title']}{SEP}{report['status']}{SEP}{report['summary']}",
                "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None,
                                 "content": teams_card(report)}]}

    for limit in TEAMS_LIMITS:
        report = email_report(run, comparison, notes or [], limit)
        message = message_of(report)
        if len(json.dumps(message).encode("utf-8")) <= TEAMS_MAX_BYTES:
            return message
    # Too long even with empty lists: very many clusters that are not covered, or a very long error. Teams
    # would refuse it and the channel would hear nothing, so the numbers stay, the rest is cut, and it says so.
    boxes = report["boxes"]
    left_out = [f"and {plural(len(boxes) - TEAMS_SHORT_BOXES, 'more cluster')}, see the runs table"] \
        if len(boxes) > TEAMS_SHORT_BOXES else []
    report.update(alerts=[a[:MAX_ERROR_SHOWN] for a in report["alerts"]],
                  boxes=[{**b, "lines": []} for b in boxes[:TEAMS_SHORT_BOXES]],
                  more=[*report["more"], *left_out, "This report was too long for Teams and is shortened; the "
                                                    "dashboard and the runs table have all of it."])
    return message_of(report)


def send_teams(settings: Settings, message: dict[str, Any], retries: int = 2, retry_delay: float = 5) -> str:
    """Post the message to the Teams webhook. Returns the host it went to; raises when it was not taken.

    Only a failure to connect is retried: once the webhook has answered, a second attempt could post twice.
    The URL is a secret, so no error repeats it: an error names the host and what it answered."""
    url = settings.teams_webhook
    host = urllib.parse.urlsplit(url).hostname or "?"
    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=tls_context(settings.insecure, settings.ca_bundle)))
    req = urllib.request.Request(url, data=json.dumps(message).encode("utf-8"), method="POST",
                                 headers={"Content-Type": "application/json"})
    for attempt in range(retries + 1):
        try:
            with opener.open(req, timeout=settings.timeout) as response:
                response.read()
            return host
        except urllib.error.HTTPError as exc:
            said = " ".join(exc.read()[:500].decode("utf-8", errors="replace").split()).replace(url, MASKED)
            raise RuntimeError(f"the Teams webhook at {host} answered HTTP {exc.code}" + (f": {said[:300]}" if said
                                                                                        else "")) from None
        except (urllib.error.URLError, OSError) as exc:
            why = str(getattr(exc, "reason", exc)).replace(url, MASKED)
            if attempt == retries:
                raise RuntimeError(f"the Teams webhook at {host} did not answer: {why}") from None
            log.warning("Teams webhook at %s: %s; retry %d/%d in %gs", host, why, attempt + 1, retries, retry_delay)
            time.sleep(retry_delay)
    return host


def wait_for_audit(seconds: float, sleep: Callable[[float], None] | None = None) -> None:
    """Give the Ranger audit plugin of the Spark image time to write the audit of this run's SQL.

    Ranger writes audit events in batches from a background thread. When the JVM shuts down, its queue's
    stop() interrupts that thread, and if a batch is being written to S3 at that moment the write breaks
    off (RangerORCAuditWriter: InterruptedIOException) and the batch is lost. The scan itself is done by
    then; the wait only lets the last batch go out while nothing is shutting down."""
    if seconds > 0:
        log.info("waiting %gs before exit so that the Ranger audit of this run is written "
                 "(SCAN_AUDIT_WAIT_SECONDS, 0 turns it off)", seconds)
        (sleep or time.sleep)(seconds)


def scan_all(settings: Settings, api_factory: ApiFactory | None = None) -> list[TargetResult]:
    """Every target in parallel: each is its own IOMETE install, so this adds no load to any one."""
    make = client_factory(settings, api_factory)
    matcher = Matcher(settings.key, settings.value)
    with ThreadPoolExecutor(max_workers=max(1, len(settings.targets)), thread_name_prefix="target") as pool:
        return list(pool.map(lambda t: scan_target(make(t), matcher, settings.workers), settings.targets))


def print_report(run: Run, as_json: bool) -> None:
    if as_json:
        for f in run.findings:
            row = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in f.__dict__.items()}
            print(json.dumps({"run_id": run.run_id, **row}))
    else:
        header = ["cluster", "domain", "scope", "compute", "status", "created_by", "found_in", "key", "value", "secret_refs"]
        rows = [[f.cluster, f.domain_id, f.scope, f.compute_name or "-", f.compute_status or "-", f.created_by or "-",
                 f.found_in, f.config_key, f.config_value if f.config_value is not None else "(secret)",
                 ",".join(f.secret_refs) or "-"] for f in run.findings]
        widths = [max(len(str(x)) for x in col) for col in zip(header, *rows)] if rows else [len(h) for h in header]
        print("  ".join(h.ljust(w) for h, w in zip(header, widths)))
        for r in rows:
            print("  ".join(str(x).ljust(w) for x, w in zip(r, widths)))
    print()
    for r in run.targets:
        print(f"{r.name}: {r.status}, {r.domains_scanned} domain(s), {r.computes_scanned} compute(s), "
              f"{r.computes_affected} affected" + (f", error: {r.error}" if r.error else ""))
    print(f"run {run.run_id}: {run.status}, {run.findings_count} finding(s)")


def write_results(writer: IcebergWriter, run: Run) -> str | None:
    """Write the findings and the final run row, and count them back. Returns what went wrong, None when
    the tables hold the run."""
    try:
        writer.write_findings(run)
        writer.finish_run(run)
        n_runs, n_findings = writer.read_back(run)
        log.info("read back: %d run row(s), %d finding row(s) for run %s", n_runs, n_findings, run.run_id)
        if n_findings != run.findings_count:
            error = f"the findings table holds {n_findings} row(s) for this run, expected {run.findings_count}"
            log.error(error)
            return error
    except Exception as exc:  # noqa: BLE001
        log.exception("writing the result tables failed")
        return f"{type(exc).__name__}: {exc}"
    return None


def record_comparison(writer: IcebergWriter, run: Run) -> Comparison | None:
    """Compare the run with the last one and write the verdicts to the changes table. None when that failed:
    the comparison is then not used for the report either, because the next run will not find it."""
    try:
        comparison = compare(run, writer.previous_changes(run))
        writer.write_changes(comparison)
        return comparison
    except Exception as exc:  # noqa: BLE001 - the findings are written; say why the comparison is missing
        log.error("comparison with the last run failed: %s", exc)
        return None


def refresh_dashboards(settings: Settings, run: Run, writer: IcebergWriter,
                       api_factory: ApiFactory | None = None) -> bool:
    """Rewrite the link list of every dashboard built on this job's tables. False when one is left stale.

    The link list of a dashboard is text in its file, not a query: it is as fresh as the last rewrite. So
    every run rewrites it in every dashboard that is built on these tables, and says so loudly when it
    cannot. The dashboards are those registered by deploy_dashboards.py and the one SCAN_DASHBOARD_DOMAIN
    names."""
    ok = True
    named: list[Place] = ([(settings.dashboard_domain, settings.dashboard_workspace, settings.dashboard_folder)]
                          if settings.dashboard_domain else [])
    registered: list[Place] = []
    try:
        registered = [d for d in writer.registered_dashboards() if d not in named]
    except Exception as exc:  # noqa: BLE001
        log.error("the registered dashboards could not be read from %s: %s", writer.dashboards, exc)
        ok = False
    refreshed: set[Place] = set()
    for place in named + registered:
        # A dashboard named without a folder may still be where an older installer put it.
        former = [(place[0], place[1], f) for f in FORMER_DASHBOARD_FOLDERS] \
            if place in named and place[2] == DASHBOARD_FOLDER else []
        spots = [place, *former]
        for spot in spots:
            where = f"{spot[1]}/{spot[2]} of domain {spot[0]}"
            if spot in refreshed:
                break
            try:
                n_links = refresh_dashboard_links(settings, run, api_factory, spot)
                log.info("dashboard link list refreshed: %d compute page(s), %s", n_links, where)
                refreshed.add(spot)
                break
            except DashboardNotFound as exc:
                if spot != spots[-1]:
                    continue
                if place in named:
                    log.error("dashboard link list NOT refreshed: %s", exc)
                    ok = False
                else:   # registered once and removed since: nothing is stale, nothing to fail for
                    log.warning("%s; it is still registered in %s", exc, writer.dashboards)
            except Exception as exc:  # noqa: BLE001 - the tables are written; say why the links are stale
                log.error("dashboard link list NOT refreshed (%s): %s", where, exc)
                ok = False
                break
    return ok


def send_reports(settings: Settings, run: Run, comparison: Comparison | None, notes: list[str],
                 api_factory: ApiFactory | None = None,
                 mailer: Callable[[MailServer, EmailMessage], None] | None = None,
                 poster: Callable[[dict[str, Any]], str] | None = None) -> bool:
    """Send the report to the mail addresses and to the Teams channel, whichever are set: the same content,
    at the same point of the run, under the same rule. False when a report that was due did not go out.

    The user's rule: a report only when something is open, or the scan stopped and nobody knows. It then
    goes out whatever else happened before, and says what happened (notes). A clean run is silent."""
    due = bool(open_count(run, comparison) or run.error)
    if not due:
        if settings.email_to or settings.teams_webhook:
            log.info("report not %s: nothing is open (no compute with the setting, every cluster scanned completely)",
                     " or ".join(x for x in ("mailed" if settings.email_to else "", "posted to Teams"
                                             if settings.teams_webhook else "") if x))
        return True
    ok = True
    if settings.teams_webhook:
        try:
            card = teams_message(run, comparison, notes)
            host = (poster or (lambda msg: send_teams(settings, msg)))(card)
            log.info("report posted to Teams through %s: %s", host, card["summary"])
        except Exception as exc:  # noqa: BLE001 - the tables are written; say why the channel was not told
            log.error("report NOT posted to Teams: %s", exc)
            ok = False
    if settings.email_to:
        try:
            server = mail_integration(settings, api_factory)
            message = build_email(settings.email_to, server.sender, run, comparison, notes)
            (mailer or (lambda srv, msg: send_email(settings, srv, msg)))(server, message)
            # The subject is always the same, so the log quotes the text part: its title line and its numbers.
            said = message.get_body(("plain",)).get_content().split("\n")
            log.info("report mailed to %s through %s as %s: %s, %s", ", ".join(settings.email_to), server.host,
                     server.sender, said[0], said[3])
        except Exception as exc:  # noqa: BLE001 - the tables are written; say why nobody was told
            log.error("report NOT mailed to %s: %s", ", ".join(settings.email_to), exc)
            ok = False
    return ok


def record_and_report(settings: Settings, run: Run, writer: IcebergWriter, api_factory: ApiFactory | None = None,
                      mailer: Callable[[MailServer, EmailMessage], None] | None = None,
                      poster: Callable[[dict[str, Any]], str] | None = None) -> bool:
    """What a run does with its result once the scan is over: tables, comparison, dashboards, report.
    False when any of it failed. A step that failed does not hold back the report, which then says so."""
    tables_error = write_results(writer, run)
    comparison: Comparison | None = None
    dashboards_ok = True
    if not tables_error:
        # Every run is compared, mailed or not: the next run compares with what this one records.
        comparison = record_comparison(writer, run)
        dashboards_ok = refresh_dashboards(settings, run, writer, api_factory)
    notes = []
    if tables_error:
        notes.append(f"The result tables could not be written, so the dashboard does not show this run: "
                     f"{tables_error[:MAX_ERROR_SHOWN]}")
    if not dashboards_ok:
        notes.append("The link list of the dashboard could not be refreshed and still shows the previous scan.")
    reported = send_reports(settings, run, comparison, notes, api_factory, mailer, poster)
    # A comparison is only tried when the tables are written, so a missing one is a failed one here.
    return not tables_error and comparison is not None and dashboards_ok and reported


def main(argv: list[str] | None = None, env: Mapping[str, str] | None = None,
         spark_factory: Callable[[], Any] | None = None, api_factory: ApiFactory | None = None,
         mailer: Callable[[MailServer, EmailMessage], None] | None = None,
         poster: Callable[[dict[str, Any]], str] | None = None) -> int:
    args = parse_args(argv)
    env = os.environ if env is None else env
    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)-7s %(message)s")
    try:
        settings = Settings.from_env(env, args)
    except (ValueError, OSError) as exc:
        log.error("configuration: %s", exc)
        return EXIT_CONFIG_ERROR

    run = Run(run_id=str(uuid.uuid4()), started_at=now(), scanner_cluster=settings.scanner_cluster,
              config_key=settings.key, config_value=settings.value, title=settings.title)
    log.info("spark_config_scan %s: run %s, key %s value %s, %d target(s): %s", __version__, run.run_id,
             settings.key, settings.value or "(any)", len(settings.targets), ", ".join(t.name for t in settings.targets))
    if settings.insecure:
        log.warning("TLS certificates are NOT verified (SCAN_INSECURE)")

    writer: IcebergWriter | None = None
    if not args.print_only:
        spark = (spark_factory or (lambda: build_spark(settings.title)))()
        writer = IcebergWriter(spark, settings.database, settings.runs_table, settings.findings_table,
                               settings.changes_table)
        writer.ensure_tables()
        writer.start_run(run)

    results: list[TargetResult] = []
    error: str | None = None
    try:
        results = scan_all(settings, api_factory)
    except Exception as exc:  # noqa: BLE001 - the run row must record whatever stopped the scan
        error = f"{type(exc).__name__}: {exc}"
        log.exception("scan stopped")
    run.finish(results, error)

    if writer is None:
        print_report(run, args.json)
        recorded = True
    else:
        recorded = record_and_report(settings, run, writer, api_factory, mailer, poster)

    for r in run.targets:
        log.info("%s: %s, %d domain(s), %d compute(s), %d affected, %d ms%s", r.name, r.status, r.domains_scanned,
                 r.computes_scanned, r.computes_affected, r.duration_ms, f", error: {r.error}" if r.error else "")
    log.info("run %s: %s, %d finding(s) on %d compute(s)", run.run_id, run.status, run.findings_count,
             run.computes_affected)
    # A target that could not be scanned is recorded in the run row (status PARTIAL, targets[].error), not
    # reported as a job failure: IOMETE marks the run FAILED on a non-zero exit, which would hide that the other
    # targets were scanned and their findings written. Only a run that scanned nothing, or could not be
    # written, fails the job. So does a comparison that could not be recorded, a dashboard whose links could
    # not be refreshed (they would be stale) and a report that could not be mailed or posted to Teams
    # (silence means that nothing is open).
    ok = run.status in (SUCCEEDED, PARTIAL) and recorded
    if not args.print_only and spark_factory is None:
        # Only a real Spark session has a Ranger audit plugin; a session given by the caller (the tests) has not.
        wait_for_audit(settings.audit_wait)
    return EXIT_OK if ok else EXIT_PROBLEMS


if __name__ == "__main__":
    sys.exit(main())
