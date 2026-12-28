import io
import json
import re
import sys
import threading
from contextlib import redirect_stdout
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import spark_config_scan as scan  # noqa: E402

MASKED = "********"


# ------------------------------------------------------------------ fakes


class FakeCluster:
    """In-memory domains, Global Spark Settings, computes and users of one IOMETE install."""

    def __init__(self):
        self.domains: list[dict] = []
        self.settings: dict[str, list] = {}
        self.computes: dict[str, list] = {}
        self.users: list[dict] = [{"username": "alice", "email": "alice@example.com"},
                                  {"username": "bob", "email": "bob@example.com"}]
        self.down = False
        self.list_without_config = False     # older release: compute list has no sparkConfig
        self.broken: set[str] = set()        # compute ids whose GET returns 500
        self.deny_users = False
        self.forbidden: set[str] = set()     # domains whose resources answer 403 (non-admin token)
        self.unauthorized = False            # every call answers 401 (bad token)
        self.mail: dict | None = None        # Admin Console -> Email Config; None: not configured
        self.calls: list[str] = []

    def add_domain(self, did, name=None, owners=()):
        self.domains.append({"id": did, "name": name or did, "owners": list(owners)})
        self.settings.setdefault(did, [])
        self.computes.setdefault(did, [])

    def add_settings(self, did, *props):
        self.settings[did] = [{"key": k, "value": v, "isSecret": secret} for k, v, *rest in props for secret in [bool(rest and rest[0])]]

    def add_compute(self, did, cid, conf=None, status="STOPPED", created_by="alice", deleted=False, **config):
        self.computes[did].append({
            "id": cid, "name": cid, "namespace": "ns", "driverStatus": status, "isDeleted": deleted,
            "createdBy": created_by, "updatedBy": "bob", "createdAt": "2026-11-30T15:17:25.232966Z",
            "updatedAt": "2026-12-08T21:14:39Z", "sparkConfig": {"sparkConf": conf or {}, **config},
        })

    def handle(self, method, path):
        self.calls.append(path)
        if self.down:
            raise scan.ApiError(method, path, None, "connection refused")
        if self.unauthorized:
            raise scan.ApiError(method, path, 401, "unauthorized")
        path, _, _query = path.partition("?")
        if any(f"/domains/{d}/" in path for d in self.forbidden):
            raise scan.ApiError(method, path, 403, "Authorization failed")
        if path == "/api/v1/admin/domains":
            return self.domains
        if path == "/api/v1/admin/integrations/email":
            if self.mail is None:
                raise scan.ApiError(method, path, 404, "Email integration config not found")
            return {**self.mail, "password": MASKED} if self.mail.get("authRequired") else dict(self.mail)
        if path == "/api/v1/users":
            if self.deny_users:
                raise scan.ApiError(method, path, 403, "forbidden")
            return {"items": self.users, "total": len(self.users)}
        m = re.fullmatch(r"/api/v1/domains/([^/]+)/spark/settings/properties", path)
        if m:
            return [{**p, "value": MASKED} if p["isSecret"] else dict(p) for p in self.settings[m.group(1)]]
        m = re.fullmatch(r"/api/v2/domains/([^/]+)/compute", path)
        if m:
            items = self.computes[m.group(1)]
            if self.list_without_config:
                return {"items": [{k: v for k, v in c.items() if k != "sparkConfig"} for c in items]}
            return {"items": [dict(c) for c in items]}
        m = re.fullmatch(r"/api/v2/domains/([^/]+)/compute/([^/]+)", path)
        if m:
            if m.group(2) in self.broken:
                raise scan.ApiError(method, path, 500, "boom")
            return next(dict(c) for c in self.computes[m.group(1)] if c["id"] == m.group(2))
        raise scan.ApiError(method, path, 404, "not found")


class FakeApi(scan.ApiClient):
    def __init__(self, target, cluster):
        super().__init__(target)
        self.cluster = cluster

    def request(self, method, path, body=None):
        return self.cluster.handle(method, path)


class FakeRows(list):
    """Result of a SELECT: rows that answer row["column"], like pyspark's Row."""

    def collect(self):
        return list(self)


class FakeDataFrame:
    def __init__(self, spark, rows, schema):
        self.spark, self.rows, self.schema = spark, [tuple(r) for r in rows], schema

    def writeTo(self, table):
        df = self

        class Writer:
            def append(self_inner):
                df.spark.tables.setdefault(table, []).extend(df.rows)
        return Writer()

    def createOrReplaceTempView(self, name):
        self.spark.views[name] = self


class FakeResult:
    def __init__(self, value):
        self.value = value

    def collect(self):
        return [[self.value]]


class FakeSpark:
    """Just enough of a SparkSession for IcebergWriter: records SQL, keeps rows per table."""

    def __init__(self, fail_merge=False, fail_create_db=False, fail_compare=False, fail_registry=False):
        self.fail_compare, self.fail_registry = fail_compare, fail_registry
        self.sql_log: list[str] = []
        self.tables: dict[str, list[tuple]] = {}
        self.views: dict[str, FakeDataFrame] = {}
        self.fail_merge, self.fail_create_db = fail_merge, fail_create_db

    def sql(self, stmt):
        self.sql_log.append(stmt)
        if stmt.startswith("CREATE DATABASE"):
            if self.fail_create_db:
                raise RuntimeError("permission denied")
            return None
        if stmt.startswith("CREATE TABLE"):
            self.tables.setdefault(re.search(r"CREATE TABLE IF NOT EXISTS (\S+)", stmt).group(1), [])
            return None
        if stmt.startswith("MERGE INTO"):
            if self.fail_merge:
                raise RuntimeError("MERGE not supported")
            table, view = re.search(r"MERGE INTO (\S+) t USING (\S+) s", stmt).groups()
            rows = self.tables.setdefault(table, [])
            for new in self.views[view].rows:
                rows[:] = [r for r in rows if r[0] != new[0]]
                rows.append(new)
            return None
        m = re.fullmatch(r"SELECT count\(\*\) AS n FROM (\S+) WHERE run_id = '([^']+)'", stmt)
        if m:
            return FakeResult(sum(1 for r in self.tables.get(m.group(1), []) if r[0] == m.group(2)))
        # IcebergWriter.previous_changes: the rows of the latest other run in the changes table
        m = re.fullmatch(r"SELECT ([\w(), ]+) FROM (\S+) WHERE run_id = \(SELECT max_by\(run_id, scanned_at\) "
                         r"FROM (\S+) WHERE run_id <> '([^']+)'\)", stmt)
        if m:
            if self.fail_compare:
                raise RuntimeError("table not readable")
            assert m.group(2) == m.group(3)
            names = [c[0] for c in scan.CHANGE_COLUMNS]
            assert m.group(1) == ", ".join(f"unix_timestamp({c}) AS {c}" if t == "timestamp" else c
                                           for c, t, _ in scan.CHANGE_COLUMNS)
            rows = [dict(zip(names, r)) for r in self.tables.get(m.group(2), [])]
            rows = [r for r in rows if r["run_id"] != m.group(4)]
            if not rows:
                return FakeRows()
            last = max(rows, key=lambda r: r["scanned_at"])["run_id"]
            return FakeRows({c: int(v.timestamp()) if isinstance(v, datetime) else v for c, v in r.items()}
                            for r in rows if r["run_id"] == last)
        # IcebergWriter.registered_dashboards: the dashboards deploy_dashboards.py registered for these tables
        m = re.fullmatch(r"SELECT DISTINCT domain, workspace, folder FROM (\S+) WHERE runs_table = '([^']+)'", stmt)
        if m:
            if self.fail_registry:
                raise RuntimeError("table not readable")
            names = [c[0] for c in scan.DASHBOARD_COLUMNS]
            rows = [dict(zip(names, r)) for r in self.tables.get(m.group(1), [])]
            return FakeRows(r for r in rows if r["runs_table"] == m.group(2))
        raise AssertionError(f"unexpected SQL: {stmt}")

    def createDataFrame(self, rows, schema):
        assert isinstance(schema, str) and " string" in schema
        return FakeDataFrame(self, rows, schema)


# ------------------------------------------------------------------ fixtures


@pytest.fixture
def clusters():
    return {"a2": FakeCluster(), "dev": FakeCluster()}


@pytest.fixture
def api_factory(clusters):
    return lambda target: FakeApi(target, clusters[target.name])


def env_for(*names, key="spark.log.level", value="DEBUG", **extra):
    """The job's environment for these targets. The setting looked for is the one the fakes are seeded with."""
    env = {"SCAN_TARGETS": ",".join(f"{n}=https://{n}.example.com" for n in names)}
    for n in names:
        env[f"SCAN_TOKEN_{scan.env_name(n)}"] = f"token-{n}"
    if key is not None:
        env["SCAN_KEY"] = key
    if value is not None:
        env["SCAN_VALUE"] = value
    env.update(extra)
    return env


def seed(c: FakeCluster):
    c.add_domain("d1", "Domain One", owners=["owner1"])
    c.add_settings("d1", ("spark.log.level", "DEBUG"), ("spark.other", "1"), ("spark.pwd", "s3cret", True))
    c.add_compute("d1", "c-inherits", {"spark.keep": "x"}, status="ACTIVE")
    c.add_compute("d1", "c-overrides-info", {"spark.log.level": "INFO"})
    c.add_compute("d1", "c-own-debug", {"spark.log.level": "debug"},
                  sparkConfSecrets=[{"key": "spark.hadoop.fs.s3a.secret.key"}], envSecrets=[{"key": "DB_PASSWORD"}],
                  envVars={"AWS_ACCESS_KEY_ID": "AKIA123456789", "PLAIN": "1"})
    c.add_compute("d1", "c-deleted", {"spark.log.level": "DEBUG"}, deleted=True)
    c.add_domain("d2", "Domain Two", owners=[{"username": "owner2", "email": "owner2@example.com"}])
    c.add_compute("d2", "c-javaopt", javaOptions="-Dfoo=1 -Dspark.log.level=DEBUG")
    c.add_compute("d2", "c-envvar", envVars={"spark.log.level": "DEBUG"})
    c.add_compute("d2", "c-clean", {"spark.log.level": "WARN"})


def scan_one(cluster, name="a2", key="spark.log.level", value="DEBUG"):
    api = FakeApi(scan.Target(name, f"https://{name}.example.com", "t"), cluster)
    return scan.scan_target(api, scan.Matcher(key, value))


def by_compute(result):
    return {(f.compute_name, f.found_in): f for f in result.findings if f.scope == scan.SCOPE_COMPUTE}


# ------------------------------------------------------------------ scanning


def test_finds_every_place_a_compute_gets_the_key(clusters):
    seed(clusters["a2"])
    r = scan_one(clusters["a2"])
    assert r.status == scan.TARGET_OK and r.error is None
    assert r.domains_scanned == 2 and r.computes_scanned == 6  # the deleted one is skipped
    found = by_compute(r)
    assert set(found) == {("c-inherits", "domainSettings"), ("c-own-debug", "sparkConf"),
                          ("c-javaopt", "javaOptions"), ("c-envvar", "envVars")}
    assert r.computes_affected == 4
    inherited = found[("c-inherits", "domainSettings")]
    assert inherited.config_value == "DEBUG" and "inherited" in inherited.detail
    assert inherited.compute_status == "ACTIVE" and inherited.domain_name == "Domain One"
    assert inherited.domain_owners == ["owner1"]
    assert inherited.created_by == "alice" and inherited.created_by_email == "alice@example.com"
    assert inherited.updated_by == "bob" and inherited.updated_by_email == "bob@example.com"
    assert inherited.created_at == datetime(2026, 11, 30, 15, 17, 25, 232966, tzinfo=timezone.utc)
    assert inherited.updated_at == datetime(2026, 12, 8, 21, 14, 39, tzinfo=timezone.utc)
    # the compute's own INFO wins over the domain's DEBUG; a compute with its own DEBUG is listed once
    assert ("c-overrides-info", "domainSettings") not in found
    assert [f for f in r.findings if f.compute_name == "c-own-debug"] == [found[("c-own-debug", "sparkConf")]]
    assert found[("c-own-debug", "sparkConf")].config_value == "debug"


def test_domain_level_row_and_owner_objects(clusters):
    seed(clusters["a2"])
    r = scan_one(clusters["a2"])
    domain_rows = [f for f in r.findings if f.scope == scan.SCOPE_DOMAIN]
    assert len(domain_rows) == 1 and r.domains_affected == 1
    d = domain_rows[0]
    assert (d.domain_id, d.found_in, d.config_key, d.config_value) == ("d1", "domainSettings", "spark.log.level", "DEBUG")
    assert d.compute_id is None
    two = next(f for f in r.findings if f.domain_id == "d2")
    assert two.domain_owners == ["owner2@example.com"]


def test_secret_refs_and_sensitive_keys_are_listed_values_never(clusters):
    seed(clusters["a2"])
    f = by_compute(scan_one(clusters["a2"]))[("c-own-debug", "sparkConf")]
    assert f.secret_refs == ["DB_PASSWORD", "spark.hadoop.fs.s3a.secret.key"]
    assert f.sensitive_keys == ["AWS_ACCESS_KEY_ID"]
    assert "AKIA123456789" not in repr(f)


def test_sensitive_values_are_masked_and_secrets_unreadable(clusters):
    c = clusters["a2"]
    seed(c)
    r = scan_one(c, key="*", value="")
    values = {(f.compute_name, f.config_key): f.config_value for f in r.findings}
    assert values[("c-own-debug", "AWS_ACCESS_KEY_ID")] == "AKIA…6789"
    assert values[("c-own-debug", "spark.hadoop.fs.s3a.secret.key")] is None
    secret = next(f for f in r.findings if f.config_key == "DB_PASSWORD")
    assert secret.found_in == "envSecrets" and secret.detail == scan.UNREADABLE
    domain_secret = next(f for f in r.findings if f.scope == scan.SCOPE_DOMAIN and f.config_key == "spark.pwd")
    assert domain_secret.found_in == "domainSecret" and domain_secret.config_value is None
    assert "s3cret" not in repr(r.findings)


def test_value_filter_is_a_case_insensitive_glob(clusters):
    c = clusters["a2"]
    seed(c)
    assert {f.compute_name for f in scan_one(c, value="inf*").findings} == {"c-overrides-info"}
    assert {f.compute_name for f in scan_one(c, key="SPARK.LOG.*", value="").findings if f.scope == "compute"} \
        == {"c-inherits", "c-overrides-info", "c-own-debug", "c-javaopt", "c-envvar", "c-clean"}


def test_old_release_lists_computes_without_config(clusters):
    c = clusters["a2"]
    seed(c)
    c.list_without_config = True
    r = scan_one(c)
    assert r.status == scan.TARGET_OK
    assert set(by_compute(r)) == {("c-inherits", "domainSettings"), ("c-own-debug", "sparkConf"),
                                  ("c-javaopt", "javaOptions"), ("c-envvar", "envVars")}
    assert any(p.endswith("/compute/c-own-debug") for p in c.calls)


def test_one_unreadable_compute_fails_the_target_but_not_the_scan(clusters):
    c = clusters["a2"]
    seed(c)
    c.list_without_config = True
    c.broken = {"c-own-debug"}
    r = scan_one(c)
    assert r.status == scan.TARGET_FAILED and "c-own-debug" in r.error and "HTTP 500" in r.error
    assert r.computes_scanned == 5
    assert ("c-javaopt", "javaOptions") in by_compute(r)


def test_forbidden_domain_is_reported_and_the_rest_is_scanned(clusters):
    c = clusters["a2"]
    seed(c)
    c.forbidden = {"d1"}
    r = scan_one(c)
    assert r.status == scan.TARGET_FAILED
    assert r.error.startswith("2 resource(s) not readable: d1 Global Spark Settings: HTTP 403")
    assert r.domains_scanned == 1 and r.computes_scanned == 3
    assert set(by_compute(r)) == {("c-javaopt", "javaOptions"), ("c-envvar", "envVars")}


def test_bad_token_fails_the_target_at_once(clusters):
    c = clusters["a2"]
    seed(c)
    c.unauthorized = True
    r = scan_one(c)
    assert r.status == scan.TARGET_FAILED and "HTTP 401" in r.error and r.domains_scanned == 0


def test_user_list_not_allowed_leaves_emails_empty(clusters):
    c = clusters["a2"]
    seed(c)
    c.deny_users = True
    r = scan_one(c)
    assert r.status == scan.TARGET_OK
    f = by_compute(r)[("c-own-debug", "sparkConf")]
    assert f.created_by == "alice" and f.created_by_email is None


def test_down_cluster_does_not_stop_the_others(clusters, api_factory):
    clusters["a2"].down = True
    seed(clusters["dev"])
    settings = scan.Settings(targets=[scan.Target("a2", "https://a2", "t"), scan.Target("dev", "https://dev", "t")],
                             key="spark.log.level", value="DEBUG")
    results = scan.scan_all(settings, api_factory)
    assert [r.name for r in results] == ["a2", "dev"]
    assert results[0].status == scan.TARGET_FAILED and "connection refused" in results[0].error
    assert results[1].status == scan.TARGET_OK and results[1].computes_affected == 4
    run = scan.Run("r1", scan.now(), "local", "spark.log.level", "DEBUG")
    run.finish(results)
    assert run.status == scan.PARTIAL and run.targets_failed == 1 and run.findings_count == 5


def test_parse_time():
    assert scan.parse_time("2026-11-30T15:17:25.232966Z") == datetime(2026, 11, 30, 15, 17, 25, 232966, tzinfo=timezone.utc)
    assert scan.parse_time("2026-11-30T15:17:25.1234567Z") == datetime(2026, 11, 30, 15, 17, 25, 123456, tzinfo=timezone.utc)
    assert scan.parse_time("2026-11-30T15:17:25Z") == datetime(2026, 11, 30, 15, 17, 25, tzinfo=timezone.utc)
    assert scan.parse_time("") is None and scan.parse_time("nonsense") is None and scan.parse_time(None) is None


# ------------------------------------------------------------------ configuration


def test_targets_from_env():
    env = {"SCAN_TARGETS": "Local_192=http://a:8080/ ; dev_team-playground=https://dev.example.com\n",
           "SCAN_TOKEN_LOCAL_192": "t1", "SCAN_TOKEN_DEV_TEAM_PLAYGROUND": " t2 "}
    targets = scan.parse_targets(env["SCAN_TARGETS"], env)
    assert targets == [scan.Target("local_192", "http://a:8080", "t1"),
                       scan.Target("dev_team-playground", "https://dev.example.com", "t2")]


@pytest.mark.parametrize("spec, env, message", [
    ("a=https://a", {}, "SCAN_TOKEN_A is not set"),
    ("https://a", {}, "must be name=uri"),
    ("a=https://a,a=https://b", {"SCAN_TOKEN_A": "t"}, "twice"),
    ("", {}, "empty"),
])
def test_bad_targets(spec, env, message):
    with pytest.raises(ValueError, match=message):
        scan.parse_targets(spec, env)


def test_targets_file(tmp_path):
    f = tmp_path / "envs.csv"
    f.write_text("﻿Name,URI,Token\n A2 ,https://a2/,tok-a2\n\ndev,https://dev,tok-dev\n", encoding="utf-8")
    assert scan.load_targets_file(f) == [scan.Target("a2", "https://a2", "tok-a2"), scan.Target("dev", "https://dev", "tok-dev")]
    f.write_text("name,uri\nx,y\n")
    with pytest.raises(ValueError, match="missing column"):
        scan.load_targets_file(f)


def test_settings_from_env_and_args():
    env = env_for("a2", "dev", key="spark.*", value="", SCAN_DATABASE="spark_catalog.other_db", SCAN_WORKERS="3",
                  SCAN_SOURCE_CLUSTER="a2")
    s = scan.Settings.from_env(env, scan.parse_args(["--print", "--only", "dev"]))
    assert [t.name for t in s.targets] == ["dev"]
    assert (s.key, s.value, s.database, s.workers, s.scanner_cluster) == ("spark.*", None, "spark_catalog.other_db", 3, "a2")
    s = scan.Settings.from_env(env_for("a2"), scan.parse_args([]))
    assert (s.key, s.value, s.database, s.title) == ("spark.log.level", "DEBUG", scan.DEFAULT_DATABASE, scan.DEFAULT_TITLE)
    with pytest.raises(ValueError, match="unknown target"):
        scan.Settings.from_env(env_for("a2"), scan.parse_args(["--print", "--only", "nope"]))
    with pytest.raises(ValueError, match="SCAN_TARGETS"):
        scan.Settings.from_env({}, scan.parse_args([]))


def test_main_config_error_exit_code(api_factory):
    assert scan.main(["--print"], env={}, api_factory=api_factory) == scan.EXIT_CONFIG_ERROR


# ------------------------------------------------------------------ end to end with a fake Spark


def test_main_writes_both_tables(clusters, api_factory):
    seed(clusters["a2"])
    seed(clusters["dev"])
    spark = FakeSpark()
    code = scan.main([], env=env_for("a2", "dev", SCAN_SOURCE_CLUSTER="a2"), spark_factory=lambda: spark,
                     api_factory=api_factory)
    assert code == scan.EXIT_OK
    runs = "spark_catalog.iomete_system_db.spark_config_scan_runs"
    findings = "spark_catalog.iomete_system_db.spark_config_scan_findings"
    assert spark.sql_log[0] == "CREATE DATABASE IF NOT EXISTS spark_catalog.iomete_system_db"
    create_runs, create_findings = spark.sql_log[1], spark.sql_log[2]
    assert create_runs.startswith(f"CREATE TABLE IF NOT EXISTS {runs} (") and "PARTITIONED BY (days(started_at))" in create_runs
    assert "USING iceberg" in create_runs and "COMMENT 'Unique id of the scan run" in create_runs
    assert create_findings.startswith(f"CREATE TABLE IF NOT EXISTS {findings} (") and "days(scanned_at)" in create_findings
    assert any(s.startswith(f"MERGE INTO {runs}") for s in spark.sql_log)

    assert len(spark.tables[runs]) == 1  # the RUNNING row was replaced
    row = dict(zip([c[0] for c in scan.RUN_COLUMNS], spark.tables[runs][0]))
    assert row["status"] == scan.SUCCEEDED and row["ended_at"] is not None and row["scanner_cluster"] == "a2"
    assert (row["targets_total"], row["targets_failed"], row["domains_scanned"], row["computes_scanned"],
            row["computes_affected"], row["findings"]) == (2, 0, 4, 12, 8, 10)
    assert [t[0] for t in row["targets"]] == ["a2", "dev"] and all(t[2] == scan.TARGET_OK for t in row["targets"])
    assert row["scanner_version"] == scan.__version__

    rows = [dict(zip([c[0] for c in scan.FINDING_COLUMNS], r)) for r in spark.tables[findings]]
    assert len(rows) == 10 and {r["run_id"] for r in rows} == {row["run_id"]}
    assert {r["cluster"] for r in rows} == {"a2", "dev"}
    own = next(r for r in rows if r["cluster"] == "a2" and r["compute_name"] == "c-own-debug")
    assert own["secret_refs"] == ["DB_PASSWORD", "spark.hadoop.fs.s3a.secret.key"] and own["found_in"] == "sparkConf"
    assert own["scanned_at"] == row["started_at"]
    domain_row = next(r for r in rows if r["scope"] == "domain" and r["cluster"] == "dev")
    assert domain_row["compute_id"] is None and domain_row["domain_owners"] == ["owner1"]


def test_run_fails_the_job_only_when_no_target_could_be_scanned(clusters, api_factory):
    clusters["a2"].down = True
    clusters["dev"].down = True
    spark = FakeSpark()
    code = scan.main([], env=env_for("a2", "dev"), spark_factory=lambda: spark, api_factory=api_factory)
    assert code == scan.EXIT_PROBLEMS
    runs = spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"]
    row = dict(zip([c[0] for c in scan.RUN_COLUMNS], runs[0]))
    assert row["status"] == scan.FAILED and row["targets_failed"] == 2


def test_run_row_is_recorded_before_the_scan_and_on_partial_failure(clusters, api_factory):
    seed(clusters["dev"])
    clusters["a2"].down = True
    spark = FakeSpark()
    code = scan.main([], env=env_for("a2", "dev"), spark_factory=lambda: spark, api_factory=api_factory)
    assert code == scan.EXIT_OK  # an unreachable target is recorded in the run row, it does not fail the job
    runs = spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"]
    assert len(runs) == 1
    row = dict(zip([c[0] for c in scan.RUN_COLUMNS], runs[0]))
    assert row["status"] == scan.PARTIAL and row["targets_failed"] == 1
    failed = next(t for t in row["targets"] if t[0] == "a2")
    assert failed[2] == scan.TARGET_FAILED and "connection refused" in failed[7]
    # the RUNNING row went in before any target was read
    first_write = spark.sql_log.index(next(s for s in spark.sql_log if s.startswith("MERGE")))
    assert first_write > 2


def test_merge_failure_falls_back_to_append(clusters, api_factory):
    seed(clusters["a2"])
    spark = FakeSpark(fail_merge=True, fail_create_db=True)
    assert scan.main([], env=env_for("a2"), spark_factory=lambda: spark, api_factory=api_factory) == scan.EXIT_OK
    runs = spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"]
    assert [r[3] for r in runs] == [scan.RUNNING, scan.SUCCEEDED]


def test_custom_database_and_table_names(clusters, api_factory):
    seed(clusters["a2"])
    spark = FakeSpark()
    env = env_for("a2", SCAN_DATABASE="spark_catalog.ops", SCAN_RUNS_TABLE="runs_x", SCAN_FINDINGS_TABLE="findings_x",
                  SCAN_CHANGES_TABLE="changes_x")
    assert scan.main([], env=env, spark_factory=lambda: spark, api_factory=api_factory) == scan.EXIT_OK
    assert set(spark.tables) == {"spark_catalog.ops.runs_x", "spark_catalog.ops.findings_x", "spark_catalog.ops.changes_x",
                                 "spark_catalog.ops.spark_config_scan_dashboards"}


def test_print_mode_needs_no_spark(clusters, api_factory, capsys):
    seed(clusters["a2"])
    code = scan.main(["--print"], env=env_for("a2"), spark_factory=lambda: pytest.fail("Spark must not start"),
                     api_factory=api_factory)
    out = capsys.readouterr().out
    assert code == scan.EXIT_OK
    assert "c-own-debug" in out and "domainSettings" in out and "a2: OK, 2 domain(s), 6 compute(s), 4 affected" in out
    assert "token-a2" not in out


def test_print_json(clusters, api_factory, capsys):
    import json
    seed(clusters["a2"])
    assert scan.main(["--print", "--json"], env=env_for("a2"), api_factory=api_factory) == scan.EXIT_OK
    lines = [json.loads(l) for l in capsys.readouterr().out.splitlines() if l.startswith("{")]
    assert len(lines) == 5 and {l["scope"] for l in lines} == {"compute", "domain"}
    assert lines[0]["run_id"] and all("created_at" in l for l in lines)


def test_row_builders_match_the_columns():
    run = scan.Run("r", scan.now(), "x", "k", "v")
    run.finish([scan.TargetResult("a", "https://a")])
    assert len(scan.run_row(run)) == len(scan.RUN_COLUMNS)
    f = scan.Finding("a", "https://a", "d", "D", [], scan.SCOPE_DOMAIN, "k", "v", "domainSettings")
    assert len(scan.finding_row(run, f)) == len(scan.FINDING_COLUMNS)
    assert scan.ddl(scan.RUN_COLUMNS).startswith("run_id string, started_at timestamp")


def test_create_table_sql_escapes_quotes_in_comments():
    sql = scan.create_table_sql("db.t", [("c", "string", "the domain's key")], "c")
    assert "COMMENT 'the domain\\'s key'" in sql
    assert scan.sql_text("a\\b'c") == "a\\\\b\\'c"
    assert not any("'" in comment for _, _, comment in scan.RUN_COLUMNS + scan.FINDING_COLUMNS)  # keep the DDL plain


# ---- console URLs and the dashboard refresh step ------------------------------------------------


def test_console_uri_is_what_findings_record(clusters, api_factory):
    seed(clusters["a2"])
    args = scan.parse_args([])
    st = scan.Settings.from_env(env_for("a2", SCAN_CONSOLE_URIS="a2=https://console.a2.example.com/"), args)
    assert st.targets[0].uri == "https://a2.example.com" and st.targets[0].console == "https://console.a2.example.com"
    result = scan.scan_all(st, api_factory)[0]
    assert {f.cluster_uri for f in result.findings} == {"https://console.a2.example.com"}
    with pytest.raises(ValueError, match="unknown target"):
        scan.Settings.from_env(env_for("a2", SCAN_CONSOLE_URIS="zz=https://z"), args)


def test_dashboard_settings_come_from_env():
    st = scan.Settings.from_env(env_for("a2", SCAN_DASHBOARD_DOMAIN="analytics", SCAN_DASHBOARD_WORKSPACE="personal",
                                        SCAN_DASHBOARD_FOLDER="x"), scan.parse_args([]))
    assert (st.dashboard_domain, st.dashboard_workspace, st.dashboard_folder) == ("analytics", "personal", "x")
    assert scan.Settings.from_env(env_for("a2"), scan.parse_args([])).dashboard_domain == ""
    with pytest.raises(ValueError, match="SCAN_DASHBOARD_WORKSPACE"):
        scan.Settings.from_env(env_for("a2", SCAN_DASHBOARD_WORKSPACE="nope"), scan.parse_args([]))


def test_a_dashboard_that_cannot_be_refreshed_fails_the_job_after_the_tables_are_written(clusters, api_factory):
    seed(clusters["a2"])
    spark = FakeSpark()
    env = env_for("a2", SCAN_SOURCE_CLUSTER="a2", SCAN_DASHBOARD_DOMAIN="default")  # the fake has no SQL workspace
    assert scan.main([], env=env, spark_factory=lambda: spark, api_factory=api_factory) == scan.EXIT_PROBLEMS
    assert spark.tables["spark_catalog.iomete_system_db.spark_config_scan_findings"]
    # without the setting the same run is fine and no workspace call is made
    clusters["a2"].calls.clear()
    assert scan.main([], env=env_for("a2", SCAN_SOURCE_CLUSTER="a2"), spark_factory=FakeSpark,
                     api_factory=api_factory) == scan.EXIT_OK
    assert not [c for c in clusters["a2"].calls if "/sql/" in c]


def test_a_token_that_a_server_echoes_in_an_error_is_masked():
    """Error texts go to the log, the runs table and the report mail, so the token must never be in one."""
    import io
    import urllib.error
    client = scan.ApiClient(scan.Target("a2", "https://a2.example.com", "tok-secret-123"), retries=0)

    def refuse(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", {}, io.BytesIO(
            b'{"errorMessage":"token tok-secret-123 may not read this"}'))
    client.opener.open = refuse
    with pytest.raises(scan.ApiError) as caught:
        client.get("/api/v1/admin/domains")
    assert "tok-secret-123" not in caught.value.body and "tok-secret-123" not in str(caught.value)
    assert scan.error_text(scan.error_detail(caught.value)) == f"HTTP 403: token {scan.MASKED} may not read this"


def test_the_job_waits_for_the_ranger_audit_before_it_exits(monkeypatch):
    slept = []
    scan.wait_for_audit(10, slept.append)
    scan.wait_for_audit(0, slept.append)
    assert slept == [10]
    settings = lambda **env: scan.Settings.from_env(env_for("a2", **env), scan.parse_args([]))
    assert settings().audit_wait == 10 and settings(SCAN_AUDIT_WAIT_SECONDS="2.5").audit_wait == 2.5
    assert settings(SCAN_AUDIT_WAIT_SECONDS="0").audit_wait == 0
    for bad in ("soon", "-1", "301"):
        with pytest.raises(ValueError, match="SCAN_AUDIT_WAIT_SECONDS"):
            settings(SCAN_AUDIT_WAIT_SECONDS=bad)

    # Only after a run with a real Spark session, which is the one with a Ranger plugin, and after
    # everything else: the tables are written and the job's exit code is decided.
    cluster = FakeCluster()
    seed(cluster)
    monkeypatch.setattr(scan.time, "sleep", lambda s: slept.append(("main", s)))
    spark = FakeSpark()
    monkeypatch.setattr(scan, "build_spark", lambda name: spark)
    api = lambda t: FakeApi(t, cluster)
    assert scan.main([], env=env_for("a2", SCAN_AUDIT_WAIT_SECONDS="7"), api_factory=api) == scan.EXIT_OK
    assert slept[-1] == ("main", 7.0) and spark.tables
    slept.clear()
    assert scan.main([], env=env_for("a2"), spark_factory=FakeSpark, api_factory=api) == scan.EXIT_OK
    assert scan.main(["--print"], env=env_for("a2"), api_factory=api) == scan.EXIT_OK
    assert slept == []


# ------------------------------------------------------------------ answers and settings that are not as expected


def test_an_answer_of_an_unknown_shape_fails_that_cluster_only(clusters, api_factory):
    """Whatever goes wrong while one cluster is scanned stays in that cluster: the others are scanned and
    written, and the run says which one broke off."""
    seed(clusters["a2"])
    seed(clusters["dev"])
    clusters["dev"].computes["d2"][0]["sparkConfig"] = "not an object"    # the scan trips over it half way
    spark = FakeSpark()
    code = scan.main([], env=env_for("a2", "dev"), spark_factory=lambda: spark, api_factory=api_factory)
    assert code == scan.EXIT_OK
    run = dict(zip([c[0] for c in scan.RUN_COLUMNS], spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"][-1]))
    assert run["status"] == scan.PARTIAL and run["error"] is None and run["targets_failed"] == 1
    by_name = {t[0]: t for t in run["targets"]}
    assert by_name["a2"][2] == scan.TARGET_OK
    assert by_name["dev"][2] == scan.TARGET_FAILED and by_name["dev"][-1].startswith("scan broke off: AttributeError")
    # What was found before it broke off is kept, and nothing of the cluster counts as looked at.
    r = scan_one(clusters["dev"], "dev")
    assert r.unread is None and {f.domain_id for f in r.findings} == {"d1"}


def test_an_envs_file_row_with_too_many_values_is_a_configuration_error(tmp_path):
    f = tmp_path / "envs.csv"
    f.write_text("name,uri,token\na2,https://a2,tok,with-a-comma\n", encoding="utf-8")
    with pytest.raises(ValueError, match="envs.csv:2: more values than columns"):
        scan.load_targets_file(f)
    f.write_text('name,uri,token\na2,https://a2,"tok,with-a-comma"\n', encoding="utf-8")
    assert scan.load_targets_file(f)[0].token == "tok,with-a-comma"
    assert scan.main(["--print", "--targets-file", str(tmp_path / "nope.csv")], env={}) == scan.EXIT_CONFIG_ERROR


@pytest.mark.parametrize("setting, value, message", [
    ("SCAN_WORKERS", "many", "SCAN_WORKERS must be 1..32"),
    ("SCAN_WORKERS", "0", "SCAN_WORKERS must be 1..32"),
    ("SCAN_TIMEOUT", "soon", "SCAN_TIMEOUT must be a number of seconds"),
    ("SCAN_TIMEOUT", "0", "SCAN_TIMEOUT must be a number of seconds"),
    ("SCAN_TIMEOUT", "nan", "SCAN_TIMEOUT must be a number of seconds"),
])
def test_a_setting_that_is_not_a_number_is_named(setting, value, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        scan.Settings.from_env(env_for("a2", **{setting: value}), scan.parse_args([]))
    assert scan.Settings.from_env(env_for("a2", SCAN_TIMEOUT="5"), scan.parse_args([])).timeout == 5
    assert scan.Settings.from_env(env_for("a2"), scan.parse_args([])).timeout == scan.DEFAULT_TIMEOUT


def test_an_answer_that_is_not_json_is_an_error_of_the_cluster_not_a_missing_answer():
    """The login page of a proxy in front of the API: the cluster answered, so it is not unreachable, asking
    again gets the same page, and a token the page repeats is masked."""
    client = scan.ApiClient(scan.Target("a2", "https://a2.example.com", "tok-secret-123"), retries=2, retry_delay=0)
    asked = []

    class Page:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return self.body

    def answer(request, timeout=None):
        asked.append(request.full_url)
        return Page()
    client.opener.open = answer
    Page.body = b"<!DOCTYPE html>\n<html><title>Sign in</title> tok-secret-123</html>"
    with pytest.raises(scan.ApiError) as caught:
        client.get("/api/v1/admin/domains")
    assert len(asked) == 1 and caught.value.status == 200 and not caught.value.environment_level
    assert scan.error_detail(caught.value) == f"HTTP 200: the answer is not JSON: <!DOCTYPE html> <html><title>Sign in</title> {scan.MASKED}</html>"
    Page.body = b'  {"items": [1]} '
    assert client.get("/x") == {"items": [1]}
    Page.body = b" \n"
    assert client.get("/x") is None
    # In a scan it is the cluster's error in these words, and the report calls the cluster not scanned.
    Page.body = b"<html>Sign in</html>"
    result = scan.scan_target(client, scan.Matcher("spark.log.level", "DEBUG"))
    assert result.status == scan.TARGET_FAILED and result.error == "HTTP 200: the answer is not JSON: <html>Sign in</html>"
    assert scan.coverage(result) == "not scanned"


def test_only_some_targets_is_for_print_and_never_for_a_run_that_writes_the_tables():
    """The next run compares with the last one that wrote the tables. A cluster that run left out would
    count as taken off the list, and its open computes would come back as new."""
    with pytest.raises(ValueError, match="--only needs --print"):
        scan.Settings.from_env(env_for("a2", "dev"), scan.parse_args(["--only", "dev"]))
    spark = FakeSpark()
    code = scan.main(["--only", "dev"], env=env_for("a2", "dev"), spark_factory=lambda: spark,
                     api_factory=lambda target: None)
    assert code == 2 and not spark.sql_log


def test_a_redirect_is_not_followed_so_the_token_stays_with_the_target():
    """A proxy in front of the API that sends the request on to its login host: urllib would follow and
    hand that host the token."""
    seen = []

    class Elsewhere(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(dict(self.headers))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"items": []}')

        def log_message(self, *args):
            pass

    class Proxy(BaseHTTPRequestHandler):
        code = 302

        def do_GET(self):
            self.send_response(self.code)
            self.send_header("Location", f"http://127.0.0.1:{elsewhere.server_port}/login?next=tok-secret-123")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    elsewhere, proxy = HTTPServer(("127.0.0.1", 0), Elsewhere), HTTPServer(("127.0.0.1", 0), Proxy)
    for server in (elsewhere, proxy):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        client = scan.ApiClient(scan.Target("a2", f"http://127.0.0.1:{proxy.server_port}", "tok-secret-123"),
                                retries=2, retry_delay=0)
        for code in (301, 302, 303, 307, 308):
            Proxy.code = code
            with pytest.raises(scan.ApiError) as caught:
                client.get("/api/v1/admin/domains")
            assert caught.value.status == code and not caught.value.environment_level
            assert caught.value.body.startswith(
                f"redirected to http://127.0.0.1:{elsewhere.server_port}/login, not followed")
            assert "tok-secret-123" not in str(caught.value)
        result = scan.scan_target(client, scan.Matcher("spark.log.level", "DEBUG"))
        assert result.status == scan.TARGET_FAILED and result.error.startswith("HTTP 308: redirected to ")
        assert seen == []
    finally:
        for server in (elsewhere, proxy):
            server.shutdown()
            server.server_close()


def test_a_paged_list_is_read_to_its_end_with_or_without_a_total():
    items = [{"id": i} for i in range(250)]

    def read(answer, path="/api/v1/users"):
        """The items paged() yields from a server that gives answer(page), and the pages it asked for."""
        asked = []

        class Api:
            def get(self, url):
                assert url.startswith(path + ("&" if "?" in path else "?")) and url.endswith("&size=100")
                asked.append(int(re.search(r"page=(\d+)", url).group(1)))
                return answer(asked[-1])
        return list(scan.paged(Api(), path)), asked

    def page(n):
        return items[n * 100:(n + 1) * 100]

    assert read(lambda n: {"items": page(n), "total": 250}) == (items, [0, 1, 2])
    # No total: until a page is not full. Before, the list ended after its first page.
    assert read(lambda n: {"items": page(n)}, "/x?a=1") == (items, [0, 1, 2])
    assert read(lambda n: {"items": page(n) if n < 2 else []}) == (items[:200], [0, 1, 2])
    # A server that takes no page number gives the same items again: they are not counted twice.
    assert read(lambda n: {"items": items[:100]}) == (items[:100], [0, 1])
    assert read(lambda n: items) == (items, [0])                    # a bare list is the whole list
    assert read(lambda n: {"items": [], "total": 0}) == ([], [0])


def test_a_mail_address_is_checked_once_for_the_setting_and_once_for_links():
    """SCAN_EMAIL_TO takes any address; an owner becomes a mailto: link only when the address needs no
    escaping, in the mail and in the Teams card alike."""
    assert scan.email_settings({"SCAN_EMAIL_TO": "o'brien@example.com"})["email_to"] == ["o'brien@example.com"]
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    people = ["plain@example.com", "o'brien@example.com", "odd(one)@example.com"]
    findings = [scan.Finding("a2", "https://a2", "d1", "Domain One", [], scan.SCOPE_COMPUTE, "spark.log.level", "DEBUG",
                             "sparkConf", compute_id=f"c{i}", compute_name=f"c{i}", compute_status="STOPPED",
                             updated_by_email=p) for i, p in enumerate(people)]
    run.finish([scan.TargetResult("a2", "https://a2", findings=findings, computes_affected=3, domains_scanned=1)])
    report = scan.email_report(run, scan.compare(run, []), [])
    page, card = scan.email_html(report), str(scan.teams_card(report))
    assert page.count("mailto:") == 1 and "mailto:plain@example.com" in page
    assert card.count("mailto:") == 1 and "mailto:plain@example.com" in card
    assert "o&#x27;brien@example.com" in page and "odd(one)@example.com" in page


# ------------------------------------------------------------------ any setting, not one in particular


def test_the_setting_to_look_for_is_given_not_built_in(clusters, api_factory, capsys):
    """The job has no setting of its own: without SCAN_KEY it does not start, and without SCAN_VALUE the key
    being there at all is the finding."""
    with pytest.raises(ValueError, match="set SCAN_KEY"):
        scan.Settings.from_env(env_for("a2", key=None, value=None), scan.parse_args([]))
    assert scan.main(["--print"], env=env_for("a2", key=None), api_factory=api_factory) == scan.EXIT_CONFIG_ERROR
    any_value = scan.Settings.from_env(env_for("a2", key="spark.sql.shuffle.partitions", value=None), scan.parse_args([]))
    assert (any_value.key, any_value.value) == ("spark.sql.shuffle.partitions", None)
    assert scan.Settings.from_env(env_for("a2", key=None, value=None), scan.parse_args(["--key", "x.y"])).key == "x.y"

    # Another setting altogether, by pattern, with any value: found where it is and nowhere else.
    c = clusters["a2"]
    c.add_domain("d1", "Domain One")
    c.add_settings("d1", ("spark.dynamicAllocation.enabled", "true"))
    c.add_compute("d1", "c-own", {"spark.dynamicAllocation.maxExecutors": "50"}, status="ACTIVE")
    c.add_compute("d1", "c-overrides", {"spark.dynamicAllocation.enabled": "false"})
    c.add_compute("d1", "c-debug-only", {"spark.log.level": "DEBUG"}, envVars={"OTHER": "1"})
    capsys.readouterr()
    code = scan.main(["--print", "--json"], env=env_for("a2", key="spark.dynamicAllocation.*", value=None),
                     api_factory=api_factory)
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert code == scan.EXIT_OK
    assert sorted((r["scope"], r["compute_name"], r["config_key"], r["config_value"], r["found_in"]) for r in rows) == [
        ("compute", "c-debug-only", "spark.dynamicAllocation.enabled", "true", "domainSettings"),
        ("compute", "c-overrides", "spark.dynamicAllocation.enabled", "false", "sparkConf"),
        ("compute", "c-own", "spark.dynamicAllocation.enabled", "true", "domainSettings"),
        ("compute", "c-own", "spark.dynamicAllocation.maxExecutors", "50", "sparkConf"),
        ("domain", None, "spark.dynamicAllocation.enabled", "true", "domainSettings"),
    ]
    # A value pattern narrows it: only where the setting is on.
    capsys.readouterr()
    scan.main(["--print", "--json"], env=env_for("a2", key="spark.dynamicAllocation.enabled", value="true"),
              api_factory=api_factory)
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert sorted(r["compute_name"] for r in rows if r["scope"] == "compute") == ["c-debug-only", "c-own"]


def test_a_deployment_names_its_own_report(clusters, api_factory):
    """SCAN_TITLE is what the mail, the Teams card and the Spark application are called, so that two
    deployments that look for different settings can be told apart."""
    seed(clusters["a2"])
    env = env_for("a2", SCAN_TITLE="  Computes with   DEBUG logging ")
    settings = scan.Settings.from_env(env, scan.parse_args([]))
    assert settings.title == "Computes with DEBUG logging"
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", settings.key, settings.value,
                   title=settings.title)
    run.finish(scan.scan_all(settings, api_factory))
    report = scan.email_report(run, scan.compare(run, []), [])
    assert report["subject"] == report["title"] == "Computes with DEBUG logging"
    assert scan.build_email(["a@b.c"], "S <s@x.io>", run, None)["Subject"] == "Computes with DEBUG logging"
    assert scan.teams_message(run, None)["summary"].startswith("Computes with DEBUG logging · SUCCEEDED")
    with pytest.raises(ValueError, match="SCAN_TITLE must be at most 80 characters"):
        scan.Settings.from_env(env_for("a2", SCAN_TITLE="x" * 81), scan.parse_args([]))


def test_the_version_file_is_the_version_of_the_script():
    """CI releases the image under the version in VERSION; the runs table records the script's own."""
    image, _, version = (Path(scan.__file__).with_name("VERSION")).read_text().strip().partition(":")
    assert (image, version) == ("compute-config-scan", scan.__version__)


def test_the_job_template_starts_the_released_image_with_settings_the_job_accepts():
    """job-template.json is what a marketplace card or a person creates the job from."""
    folder = Path(scan.__file__).parent
    template = json.loads((folder / "job-template.json").read_text())
    assert template["image"] == "iomete/" + (folder / "VERSION").read_text().strip()
    assert template["applicationType"] == "python"
    # The main file is where the Dockerfile puts the script.
    dockerfile = (folder / "Dockerfile").read_text()
    assert "WORKDIR /app" in dockerfile and "COPY spark_config_scan.py ./" in dockerfile
    assert template["mainApplicationFile"] == "local:///app/spark_config_scan.py"
    # With a token for its example cluster, the template's settings are a valid configuration.
    settings = scan.Settings.from_env({**template["envVars"], "SCAN_TOKEN_MY_CLUSTER": "t"}, scan.parse_args([]))
    assert (settings.key, settings.value, settings.title) == ("spark.log.level", "DEBUG", scan.DEFAULT_TITLE)
    assert [t.name for t in settings.targets] == [settings.scanner_cluster] == ["my_cluster"]
