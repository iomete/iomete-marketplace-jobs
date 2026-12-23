"""deploy_dashboards: the .dash documents the IOMETE SQL Editor reads, and the workspace calls."""

import json

import pytest

import deploy_dashboards as dd
import spark_config_scan as scan
from spark_config_scan import ApiError, Target
from test_spark_config_scan import FakeCluster, FakeSpark, env_for, seed

RUNS = "spark_catalog.iomete_system_db.spark_config_scan_runs"
FINDINGS = "spark_catalog.iomete_system_db.spark_config_scan_findings"


@pytest.fixture(scope="module")
def docs():
    return dict(dd.all_dashboards("my-compute", "spark_catalog.iomete_system_db", "spark_config_scan_runs",
                                  "spark_config_scan_findings"))


def test_one_dashboard_in_the_editor_format(docs):
    assert set(docs) == {"compute-config-scan.dash"}
    assert len(docs["compute-config-scan.dash"]["widgets"]) == 8  # five tiles, the links, one chart, one table
    for doc in docs.values():
        assert doc["version"] == 2 and doc["name"] and doc["computeId"] == "my-compute"
        json.dumps(doc)  # serialisable as the file content


def test_every_widget_is_in_one_group_and_inside_the_grid(docs):
    for doc in docs.values():
        grouped = [w for g in doc["groups"] for w in g["widgetIds"]]
        assert sorted(grouped) == sorted(doc["widgets"])  # each widget in exactly one group
        for g in doc["groups"]:
            cells = set()
            for wid in g["widgetIds"]:
                lay = doc["widgets"][wid]["gridLayout"]
                assert lay["xLocation"] + lay["width"] <= dd.GRID_COLUMNS
                area = {(x, y) for x in range(lay["xLocation"], lay["xLocation"] + lay["width"])
                        for y in range(lay["yLocation"], lay["yLocation"] + lay["height"])}
                assert not cells & area, f"{doc['name']}: widgets overlap in group {g['name']}"
                cells |= area


def test_widgets_have_what_the_editor_needs_to_draw(docs):
    for doc in docs.values():
        for w in doc["widgets"].values():
            assert w["chartConfig"]["chartType"] and w["viewMode"] in ("chart", "table")
            if w.get("widgetType") == "text":
                assert w["description"]  # the markdown
                continue
            sql = w["query"]["sql"]
            assert sql and "{" not in sql, f"unformatted placeholder in {w['name']}"
            assert RUNS in sql or FINDINGS in sql
            assert w["query"]["namespace"] == "spark_catalog.iomete_system_db"  # catalog.database, for IOMETE 4
            if w["viewMode"] == "chart":
                measures = w["chartConfig"]["measureFields"]
                assert measures and all(m["aggr"] in ("sum", "value") for m in measures), w["name"]
                if w["chartConfig"]["chartType"] not in ("bignumber", "text"):
                    assert w["chartConfig"]["dimensionFields"], w["name"]


def test_queries_only_use_columns_the_job_writes(docs):
    known = {n for n, _, _ in scan.RUN_COLUMNS + scan.FINDING_COLUMNS}
    known |= {"name", "uri", "duration_ms"}  # fields of the targets struct
    for doc in docs.values():
        for w in doc["widgets"].values():
            for m in w["chartConfig"]["measureFields"] + w["chartConfig"]["dimensionFields"]:
                assert m["field"] in w["query"]["sql"], f"{w['name']}: {m['field']} not selected"
    sql = " ".join(w["query"]["sql"] for d in docs.values() for w in d["widgets"].values())
    for col in ("compute_status", "targets_failed", "computes_scanned"):
        assert col in known and col in sql


def test_cluster_chart_tells_no_issue_from_no_data(docs):
    chart = next(w for w in docs["compute-config-scan.dash"]["widgets"].values()
                 if w["name"].startswith("With the setting, per cluster"))
    sql = chart["query"]["sql"]
    # driven by the clusters of the latest scan, so a clean cluster still gets a (zero) bar ...
    assert "FROM clusters c LEFT JOIN hits h" in sql and "coalesce(h.running, 0)" in sql
    assert "explode(r.targets)" in sql
    # ... and one the scan could not read is not shown as clean
    assert "WHEN c.status = 'OK' THEN c.cluster ELSE concat('* ', c.cluster)" in sql
    assert "* = scan incomplete" in chart["name"]


def test_every_row_fills_the_grid_and_the_uncovered_clusters_come_last(docs):
    doc = docs["compute-config-scan.dash"]
    rows = {}
    for w in doc["widgets"].values():
        rows.setdefault(w["gridLayout"]["yLocation"], []).append(w)
    assert len(rows) == 3
    for y, ws in rows.items():
        assert sum(w["gridLayout"]["width"] for w in ws) == dd.GRID_COLUMNS
        assert len({w["gridLayout"]["height"] for w in ws}) == 1
    assert [w["name"] for w in rows[max(rows)]] == ["Clusters with partial or no scan coverage"]


def test_uncovered_clusters_panel_tells_all_scanned_from_no_data(docs):
    sql = next(w for w in docs["compute-config-scan.dash"]["widgets"].values()
               if w["name"] == "Clusters with partial or no scan coverage")["query"]["sql"]
    assert "FROM clusters WHERE status <> 'OK'" in sql and "substr(error, 1, 400) AS problem" in sql
    assert "'unreachable'" in sql and "'not scanned'" in sql and "'incomplete'" in sql
    # one summary row when nothing is missing, so an empty panel only means there is no finished scan
    assert "'scanned completely'" in sql and "HAVING count(*) > 0 AND count(CASE WHEN status <> 'OK' THEN 1 END) = 0" in sql


def test_ids_are_stable_and_tables_configurable():
    a = dict(dd.all_dashboards("c", "cat.db", "r", "f"))
    b = dict(dd.all_dashboards("c", "cat.db", "r", "f"))
    for name in a:
        assert list(a[name]["widgets"]) == list(b[name]["widgets"])  # redeploys keep widget ids
    sql = " ".join(w["query"]["sql"] for d in a.values() for w in d["widgets"].values())
    assert "cat.db.r" in sql and "cat.db.f" in sql and "iomete_system_db.spark_config" not in sql


class FakeWorkspaceApi(dd.ApiClient):
    """Shared workspace: files can be created and deleted, not edited in place."""

    def __init__(self):
        super().__init__(Target("local", "http://x", "t"))
        self.files = {"default%2Fshared%2Fcompute-config-scan%2Fcompute-config-scan.dash": "old"}
        self.folders = ["compute-config-scan"]
        self.calls = []

    def request(self, method, path, body=None):
        self.calls.append((method, path.split("?")[0]))
        base = "/api/v2/domains/default/sql"
        if method == "GET" and path.startswith(f"{base}/folders?"):
            return [{"name": "Shared", "path": "default%2Fshared%2F",
                     "folders": [{"name": n, "path": f"default%2Fshared%2F{n}%2F"} for n in self.folders]}]
        if method == "GET" and path.startswith(f"{base}/folders/"):
            folder = path[len(f"{base}/folders/"):].split("?")[0]
            return {"path": folder, "worksheets": [{"name": p.rsplit("%2F", 1)[1], "path": p}
                                                   for p in self.files if p.startswith(folder)]}
        if method == "POST" and path.startswith(f"{base}/folders/"):
            self.folders.append(body["name"])
            return {}
        if method == "GET" and path.startswith(f"{base}/worksheets/"):
            return {"content": self.files[path[len(f"{base}/worksheets/"):].split("?")[0]]}
        if method == "PUT" and path.endswith("/content?" + path.split("?")[1]):
            raise ApiError(method, path, 403, "Cannot update the contents of shared workspaces")
        if method == "DELETE" and path.startswith(f"{base}/folders/"):
            folder = path[len(f"{base}/folders/"):].split("?")[0]
            assert "force=false" in path and not [p for p in self.files if p.startswith(folder)]
            self.folders.remove(folder.split("%2F")[-2])
            return None
        if method == "DELETE":
            del self.files[path[len(f"{base}/worksheets/"):].split("?")[0]]
            return None
        if method == "POST" and path == f"{base}/worksheets":
            self.files[body["folderPath"] + body["name"]] = body["content"]
            return {}
        raise AssertionError((method, path))


def test_save_replaces_a_shared_file_by_delete_and_create():
    api = FakeWorkspaceApi()
    ws = dd.Workspace(api, "default", dd.WORKSPACES["shared"])
    folder = ws.ensure_folder("compute-config-scan")
    assert ws.save(folder, "compute-config-scan.dash", "new") == "replaced"
    assert ws.save(folder, "another.dash", "h") == "created"
    assert api.files["default%2Fshared%2Fcompute-config-scan%2Fcompute-config-scan.dash"] == "new"
    assert ("DELETE", "/api/v2/domains/default/sql/worksheets/"
            "default%2Fshared%2Fcompute-config-scan%2Fcompute-config-scan.dash") in api.calls


def test_ensure_folder_creates_a_missing_folder():
    api = FakeWorkspaceApi()
    api.folders = []
    folder = dd.Workspace(api, "default", dd.WORKSPACES["shared"]).ensure_folder("compute-config-scan")
    assert folder["path"] == "default%2Fshared%2Fcompute-config-scan%2F"
    assert ("POST", "/api/v2/domains/default/sql/folders/default%2Fshared%2F") in api.calls


def test_links_markdown_lists_each_compute_page():
    rows = [{"link": "https://c1/domains/d1/computes/id-1", "compute_name": "etl[1]", "domain_name": "d1",
             "clusters": "a2, r3", "status": "ACTIVE", "person": "ann", "scan": "2026-12-10 16:11"},
            {"link": "https://c1/domains/d1/computes/id-2", "compute_name": "bi", "domain_name": "d1",
             "clusters": "a2", "status": "STOPPED", "person": "bob", "scan": "2026-12-10 16:11"}]
    text = scan.links_markdown(rows, "2026-12-10 16:11")
    assert text.startswith("**Computes to fix** · scan of 2026-12-10 16:11")
    assert "- [etl\\[1\\]](https://c1/domains/d1/computes/id-1) · d1 · a2, r3 · **ACTIVE** · ann" in text
    assert "- [bi](https://c1/domains/d1/computes/id-2) · d1 · a2 · STOPPED · bob" in text
    assert "Nothing to fix" in scan.links_markdown([], "2026-12-10 16:11")


def test_links_end_up_in_the_text_widget_and_there_is_no_details_table():
    doc = dict(dd.all_dashboards("c", "cat.db", "r", "f", links="- [x](https://c/domains/d/computes/1)"))[
        "compute-config-scan.dash"]
    texts = [w for w in doc["widgets"].values() if w.get("widgetType") == "text"]
    assert [w["description"] for w in texts] == ["- [x](https://c/domains/d/computes/1)"]
    assert [w["name"] for w in doc["widgets"].values() if w["viewMode"] == "table"] == [
        "Clusters with partial or no scan coverage"]
    assert "concat(cluster_uri, '/domains/', domain_id, '/computes/', compute_id) AS link" in dd.LINKS_SQL
    assert all(g["hideHeader"] for g in doc["groups"])


def test_obsolete_dashboard_file_is_removed():
    api = FakeWorkspaceApi()
    api.files["default%2Fshared%2Fcompute-config-scan%2Fspark-config-scan-health.dash"] = "old"
    ws = dd.Workspace(api, "default", dd.WORKSPACES["shared"])
    folder = ws.ensure_folder("compute-config-scan")
    assert ws.delete(folder, "spark-config-scan-health.dash") is True
    assert ws.delete(folder, "never-there.dash") is False
    assert "default%2Fshared%2Fcompute-config-scan%2Fspark-config-scan-health.dash" not in api.files


def test_out_writes_dash_files_without_a_cluster(tmp_path):
    assert dd.main(["--out", str(tmp_path), "--compute", "c1"]) == 0
    doc = json.loads((tmp_path / "compute-config-scan.dash").read_text())
    assert doc["computeId"] == "c1" and doc["widgets"]


def test_needs_a_host_or_an_out_folder(capsys):
    assert dd.main([]) == 2
    assert "--host" in capsys.readouterr().err


# ---- the job keeps the link list current --------------------------------------------------------

DASH = "default%2Fshared%2Fcompute-config-scan%2Fcompute-config-scan.dash"


def finding(cluster, compute, status, uri="https://a2.example.com", changed_by="ann"):
    return scan.Finding(cluster=cluster, cluster_uri=uri, domain_id="d1", domain_name="Domain 1", domain_owners=[],
                        scope="compute", config_key="spark.log.level", config_value="DEBUG", found_in="sparkConf",
                        compute_id=f"id-{compute}", compute_name=compute, compute_status=status,
                        updated_by=changed_by)


def a_run(*findings):
    run = scan.Run(run_id="r1", started_at=scan.datetime(2026, 12, 10, 6, 0, tzinfo=scan.timezone.utc),
                   scanner_cluster="a2", config_key="spark.log.level", config_value="DEBUG")
    result = scan.TargetResult(name="a2", uri="https://a2.example.com")
    result.findings = list(findings)
    run.finish([result])
    return run


def settings(**kw):
    return scan.Settings(targets=[Target("a2", "http://gateway", "t", "https://a2.example.com")],
                         scanner_cluster="a2", dashboard_domain="default", **kw)


def installed_dashboard(api):
    api.files[DASH] = json.dumps(dict(dd.all_dashboards("c", "cat.db", "r", "f"))["compute-config-scan.dash"])


def test_link_rows_merge_a_compute_seen_through_two_targets_and_put_running_first():
    rows = scan.link_rows([finding("a2", "bi", "STOPPED"), finding("a2-admin", "bi", "STOPPED"),
                           finding("a2", "etl", "ACTIVE", changed_by="bob")])
    assert [(r["compute_name"], r["clusters"], r["person"]) for r in rows] == [
        ("etl", "a2", "bob"), ("bi", "a2, a2-admin", "ann")]
    assert rows[0]["link"] == "https://a2.example.com/domains/d1/computes/id-etl"
    with_email = finding("a2", "x", "STOPPED")
    with_email.updated_by_email = "ann@example.com"
    assert scan.link_rows([with_email])[0]["person"] == "ann@example.com"  # same as the table: email when known


def test_job_rewrites_the_link_panel_and_nothing_else():
    api = FakeWorkspaceApi()
    installed_dashboard(api)
    before = json.loads(api.files[DASH])
    n = scan.refresh_dashboard_links(settings(), a_run(finding("a2", "etl", "ACTIVE")), lambda target: api)
    after = json.loads(api.files[DASH])
    assert n == 1
    panel = next(w for w in after["widgets"].values() if w.get("name") == scan.LINKS_WIDGET)
    assert panel["description"].startswith("**Computes to fix** · scan of 2026-12-10 06:00")
    assert "- [etl](https://a2.example.com/domains/d1/computes/id-etl) · Domain 1 · a2 · **ACTIVE** · ann" in \
        panel["description"]
    for wid, w in before["widgets"].items():  # queries, charts and layout untouched
        if w.get("name") != scan.LINKS_WIDGET:
            assert after["widgets"][wid] == w
    assert after["groups"] == before["groups"]


def test_job_says_nothing_to_fix_when_the_scan_is_clean():
    api = FakeWorkspaceApi()
    installed_dashboard(api)
    assert scan.refresh_dashboard_links(settings(), a_run(), lambda target: api) == 0
    assert "Nothing to fix" in api.files[DASH]


def test_refresh_fails_loudly_when_the_dashboard_is_not_installed_or_the_host_is_unknown():
    api = FakeWorkspaceApi()
    del api.files[DASH]
    with pytest.raises(RuntimeError, match="install it with deploy_dashboards.py"):
        scan.refresh_dashboard_links(settings(), a_run(), lambda target: api)
    with pytest.raises(RuntimeError, match="not one of the targets"):
        scan.refresh_dashboard_links(scan.Settings(targets=[Target("a2", "http://x", "t")], scanner_cluster="other",
                                                   dashboard_domain="default"), a_run(), lambda target: api)


# ---- the dashboard registers itself, and every run of the job refreshes what is registered -------

REGISTRY = "spark_catalog.iomete_system_db.spark_config_scan_dashboards"


class ClusterWithWorkspace(FakeWorkspaceApi):
    """One cluster: the REST API the scan reads, and the SQL workspace the dashboard is in."""

    def __init__(self, cluster):
        super().__init__()
        self.cluster, self.workspace_down = cluster, False

    def request(self, method, path, body=None):
        if "/sql/" not in path:
            return self.cluster.handle(method, path)
        if self.workspace_down:
            raise ApiError(method, path, 403, "no access to the workspace")
        return super().request(method, path, body)


def registered(domain="default", runs_table="spark_config_scan_runs"):
    return (domain, "shared", "compute-config-scan", "compute-config-scan.dash", runs_table,
            scan.datetime(2026, 12, 1, tzinfo=scan.timezone.utc))


def links_panel(api) -> str:
    doc = json.loads(api.files[DASH])
    return next(w for w in doc["widgets"].values() if w.get("name") == scan.LINKS_WIDGET)["description"]


def test_every_run_refreshes_a_registered_dashboard_whatever_the_job_definition_says(monkeypatch):
    cluster = FakeCluster()
    seed(cluster)
    api = ClusterWithWorkspace(cluster)
    installed_dashboard(api)
    spark = FakeSpark()
    spark.tables[REGISTRY] = [registered()]
    day = [scan.datetime(2026, 12, 16, 22, 46, tzinfo=scan.timezone.utc)]
    monkeypatch.setattr(scan, "now", lambda: day[0])

    def run(**env):
        return scan.main([], env=env_for("a2", **{"SCAN_SOURCE_CLUSTER": "a2", **env}), spark_factory=lambda: spark,
                         api_factory=lambda target: api)
    # The job is not told about any dashboard: no SCAN_DASHBOARD_DOMAIN, as after a redeploy that left it out.
    assert run() == scan.EXIT_OK
    assert links_panel(api).startswith("**Computes to fix** · scan of 2026-12-16 22:46")
    assert "[c-inherits](http://x/domains/d1/computes/c-inherits)" in links_panel(api)   # the fake API's own URL
    # The next run: the list shows that run, like the tiles next to it.
    day[0] = scan.datetime(2026, 12, 17, 15, 18, tzinfo=scan.timezone.utc)
    cluster.computes["d1"] = [c for c in cluster.computes["d1"] if c["id"] != "c-inherits"]
    assert run() == scan.EXIT_OK
    assert links_panel(api).startswith("**Computes to fix** · scan of 2026-12-17 15:18")
    assert "c-inherits" not in links_panel(api)
    # Naming the same dashboard in the job as well does not refresh it twice.
    api.calls.clear()
    assert run(SCAN_DASHBOARD_DOMAIN="default") == scan.EXIT_OK
    assert sum(1 for method, path in api.calls if method == "POST" and path.endswith("/sql/worksheets")) == 1

    # A list that could not be rewritten is stale, and stale must not pass as a good run.
    before = links_panel(api)
    api.workspace_down = True
    assert run() == scan.EXIT_PROBLEMS and links_panel(api) == before
    api.workspace_down = False
    assert run(SCAN_SOURCE_CLUSTER="") == scan.EXIT_PROBLEMS       # no API of its own cluster to reach it through
    unreadable = FakeSpark(fail_registry=True)
    assert scan.main([], env=env_for("a2", SCAN_SOURCE_CLUSTER="a2"), spark_factory=lambda: unreadable,
                     api_factory=lambda target: api) == scan.EXIT_PROBLEMS


def test_a_job_leaves_alone_what_is_registered_for_other_tables_or_no_longer_there():
    cluster = FakeCluster()
    seed(cluster)
    api = ClusterWithWorkspace(cluster)
    installed_dashboard(api)
    before = api.files[DASH]
    spark = FakeSpark()
    spark.tables[REGISTRY] = [registered(runs_table="runs_of_another_job")]
    args = dict(env=env_for("a2", SCAN_SOURCE_CLUSTER="a2"), spark_factory=lambda: spark, api_factory=lambda target: api)
    assert scan.main([], **args) == scan.EXIT_OK and api.files[DASH] == before
    assert not [c for c in api.calls if "/sql/" in c[1]]
    # Registered once and deleted in the console since: there is nothing to keep fresh, so nothing fails.
    spark.tables[REGISTRY] = [registered()]
    del api.files[DASH]
    assert scan.main([], **args) == scan.EXIT_OK and DASH not in api.files


def install(monkeypatch, tmp_path, *options, fail_on=None, api=None):
    """deploy_dashboards.main against the fake workspace; returns (exit code, api, the statements it ran)."""
    api, statements = api or FakeWorkspaceApi(), []
    (tmp_path / "envs.csv").write_text("name,uri,token\nlocal,http://x,t\n")
    monkeypatch.setattr(dd, "ApiClient", lambda host, **kw: api)
    monkeypatch.setattr(dd, "fetch_rows", lambda *a, **kw: [])

    def run_query(api_, domain, compute, sql, timeout=300, namespace=None):
        statements.append((domain, compute, namespace, sql))
        return (False, "permission denied") if fail_on and sql.startswith(fail_on) else (True, "0 row(s)")
    monkeypatch.setattr(dd, "run_query", run_query)
    code = dd.main(["--envs", str(tmp_path / "envs.csv"), "--host", "local", "--compute", "c1", *options])
    return code, api, statements


def test_installing_the_dashboard_registers_it_for_the_job(monkeypatch, tmp_path, capsys):
    code, api, statements = install(monkeypatch, tmp_path)
    assert code == 0 and json.loads(api.files[DASH])["widgets"]
    assert [(domain, compute, namespace) for domain, compute, namespace, _ in statements] == \
        [("default", "c1", "spark_catalog.iomete_system_db")] * 5
    create, delete, insert, *forget = (sql for *_, sql in statements)
    assert create.startswith(f"CREATE TABLE IF NOT EXISTS {REGISTRY} (") and "PARTITIONED BY" not in create
    key = ("domain = 'default' AND workspace = 'shared' AND folder = 'compute-config-scan' AND "
           "file IN ('compute-config-scan.dash', 'spark-config-exposure.dash') AND "
           "runs_table = 'spark_config_scan_runs'")
    # Installing twice leaves one row, also when the first install was under the file's former name.
    assert delete == f"DELETE FROM {REGISTRY} WHERE {key}"
    assert insert == (f"INSERT INTO {REGISTRY} VALUES ('default', 'shared', 'compute-config-scan', "
                      f"'compute-config-scan.dash', 'spark_config_scan_runs', current_timestamp())")
    # The folder had other names before: a dashboard registered there is taken off the list.
    assert forget == [f"DELETE FROM {REGISTRY} WHERE " + key.replace("folder = 'compute-config-scan'", f"folder = '{former}'")
                      for former in ("compute-debug-enabled-config-scan", "spark-config-scan")]
    assert f"registered in {REGISTRY}" in capsys.readouterr().out
    # The values line up with the columns the job reads.
    assert [c[0] for c in scan.DASHBOARD_COLUMNS] == ["domain", "workspace", "folder", "file", "runs_table",
                                                      "registered_at"]

    code, _, statements = install(monkeypatch, tmp_path, "--dry-run")
    assert code == 0 and statements == []


def test_a_dashboard_that_could_not_be_registered_is_an_error_not_a_remark(monkeypatch, tmp_path, capsys):
    code, api, _ = install(monkeypatch, tmp_path, "--domain", "default", fail_on="INSERT")
    err = capsys.readouterr().err
    assert code == 1 and DASH in api.files
    assert "could not be registered" in err and "permission denied" in err and "will NOT follow the scans" in err
    assert "SCAN_DASHBOARD_DOMAIN=default" in err


FORMER = "default%2Fshared%2Fspark-config-scan%2F"
OLD_FILE = "spark-config-exposure.dash"         # the dashboard file's name before it was compute-config-scan.dash


def test_installing_moves_the_dashboard_out_of_the_folder_it_used_to_be_in(monkeypatch, tmp_path, capsys):
    assert scan.DASHBOARD_FOLDER == "compute-config-scan"
    assert scan.FORMER_DASHBOARD_FOLDERS == ("compute-debug-enabled-config-scan", "spark-config-scan")
    assert scan.FORMER_DASHBOARD_FILES == ("spark-config-exposure.dash",)      # what the file was called there

    def cluster_with_the_old_folder(*others):
        api = FakeWorkspaceApi()
        api.files, api.folders = {FORMER + n: "old" for n in (OLD_FILE, *others)}, ["spark-config-scan"]
        return api
    api = cluster_with_the_old_folder("spark-config-scan-health.dash")
    code, _, _ = install(monkeypatch, tmp_path, api=api)
    out = capsys.readouterr().out
    assert code == 0 and list(api.files) == [DASH] and api.folders == [scan.DASHBOARD_FOLDER]
    assert "removed shared/spark-config-scan/spark-config-exposure.dash (the dashboard is in "\
           "shared/compute-config-scan now)" in out and "removed the empty folder shared/spark-config-scan" in out
    # The new one is there before the old one goes.
    writes = [c for c in api.calls if c[0] != "GET"]
    assert writes.index(("POST", "/api/v2/domains/default/sql/worksheets")) < \
        writes.index(("DELETE", f"/api/v2/domains/default/sql/worksheets/{FORMER}{OLD_FILE}"))

    # Somebody else's file in the old folder stays, and so does the folder.
    api = cluster_with_the_old_folder("their-notes.sql")
    code, _, _ = install(monkeypatch, tmp_path, api=api)
    assert code == 0 and sorted(api.files) == sorted([DASH, FORMER + "their-notes.sql"])
    assert "spark-config-scan" in api.folders and "empty folder" not in capsys.readouterr().out
    # A folder of one's own choice is taken as it is: nothing else is looked at or removed.
    api = cluster_with_the_old_folder()
    code, _, statements = install(monkeypatch, tmp_path, "--folder", "mine", api=api)
    assert code == 0 and FORMER + OLD_FILE in api.files and len(statements) == 3
    # --dry-run removes nothing.
    api = cluster_with_the_old_folder()
    code, _, _ = install(monkeypatch, tmp_path, "--dry-run", api=api)
    assert code == 0 and list(api.files) == [FORMER + OLD_FILE]


def test_the_job_finds_a_named_dashboard_that_is_still_in_the_former_folder(monkeypatch):
    """A job deployed with --dashboard-domain before the folder was renamed, on a cluster whose dashboard has
    not been installed again: the default folder is empty, and the links must not go stale for that."""
    cluster = FakeCluster()
    seed(cluster)
    api = ClusterWithWorkspace(cluster)
    installed_dashboard(api)
    api.files, api.folders = {FORMER + OLD_FILE: api.files[DASH]}, ["spark-config-scan"]       # old folder, old name
    env = env_for("a2", SCAN_SOURCE_CLUSTER="a2", SCAN_DASHBOARD_DOMAIN="default")
    assert scan.main([], env=env, spark_factory=FakeSpark, api_factory=lambda t: api) == scan.EXIT_OK
    panel = next(w for w in json.loads(api.files[FORMER + OLD_FILE])["widgets"].values()
                 if w.get("name") == scan.LINKS_WIDGET)
    assert "c-inherits" in panel["description"]
    # In neither folder: that is an error for a dashboard the job was told about.
    api.files.clear()
    assert scan.main([], env=env, spark_factory=FakeSpark, api_factory=lambda t: api) == scan.EXIT_PROBLEMS
