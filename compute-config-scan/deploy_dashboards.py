#!/usr/bin/env python3
"""Install the scan's dashboard in an IOMETE SQL workspace, folder compute-config-scan.

The folder had other names before (compute-debug-enabled-config-scan, spark-config-scan). An install into
the default folder removes the dashboard from an old folder (and the folder, when nothing else is in it)
and its registration, so that a workspace never shows two.

IOMETE's SQL Editor keeps a dashboard as a `.dash` file (JSON: widgets with a SQL query, a chart
config and a grid position) in a workspace folder. This script builds one dashboard over the tables
the job writes, "Compute config scan", and creates or replaces it in the domain's Shared workspace.
It shows the latest scan only: how many computes were scanned, how many have the setting, which ones
(with owners and a link to each compute's page), and which clusters could not be scanned fully.

The editor draws table cells as plain text, so the links are a markdown panel. This script fills it
from the latest scan and registers the dashboard in the table spark_config_scan_dashboards, where the
scan job finds it and rewrites the panel after every run, so the links always match the numbers and tables.

The widgets run on a compute of the domain, chosen in the dashboard's compute selector; --compute
sets the initial one.

Examples:

  # install or update the dashboard in local_192, folder Shared/compute-config-scan
  python deploy_dashboards.py --envs envs.csv --host local_192 --compute my-compute

  # run every widget's query once on that compute and report rows or errors, without installing
  python deploy_dashboards.py --envs envs.csv --host local_192 --compute my-compute --check --dry-run

  # write the .dash files to a folder (import them in the SQL Editor with "Import file")
  python deploy_dashboards.py --out dashboards/ --compute my-compute
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

from spark_config_scan import (DASHBOARD_COLUMNS, DASHBOARD_FILE, DASHBOARD_FOLDER, DASHBOARDS_TABLE,
                               DEFAULT_DATABASE, DEFAULT_FINDINGS_TABLE, DEFAULT_RUNS_TABLE,
                               FORMER_DASHBOARD_FILES, FORMER_DASHBOARD_FOLDERS, LINKS_WIDGET, RUNNING_COMPUTE,
                               WORKSPACES, ApiClient, ApiError, Workspace, create_table_sql, error_detail, items_of,
                               links_markdown, load_targets_file, sql_text)

DEFAULT_RUNS = DEFAULT_RUNS_TABLE            # the job's own defaults, so that the two cannot drift apart
DEFAULT_FINDINGS = DEFAULT_FINDINGS_TABLE
GRID_COLUMNS = 24          # the dashboard grid is 24 columns wide, one row is 40 px
ID_NAMESPACE = uuid.UUID("5d0c3c4e-7b8e-4f6c-9a51-2f1d3a8b6c10")
RUNNING_STATES = "(" + ", ".join(f"'{s}'" for s in RUNNING_COMPUTE) + ")"     # for SQL: ('ACTIVE', 'STARTING')
RED, ORANGE, GREEN, GREY = "#d62728", "#ff7f0e", "#2ca02c", "#8c8c8c"

# ---------------------------------------------------------------------------
# SQL. {runs} and {findings} are replaced by the full table names.
# ---------------------------------------------------------------------------

# The newest run that finished. A run row with status RUNNING is either in progress or a run that died.
LATEST = "latest AS (SELECT run_id FROM {runs} WHERE status <> 'RUNNING' ORDER BY started_at DESC LIMIT 1)"
# Affected computes of the latest run (one row per compute and matching key).
AFFECTED = ("affected AS (SELECT * FROM {findings} "
            "WHERE run_id IN (SELECT run_id FROM latest) AND scope = 'compute')")
# Who to talk to about a compute: the last person who changed it, else its creator; email when known.
OWNER = ("coalesce(nullif(updated_by_email, ''), nullif(updated_by, ''), nullif(created_by_email, ''), "
         "nullif(created_by, ''), '(unknown)')")


def with_(*ctes: str) -> str:
    return "WITH " + ",\n     ".join(ctes) + "\n"


# ---------------------------------------------------------------------------
# Widgets
# ---------------------------------------------------------------------------


def fields(*names: str | tuple[str, str]) -> list[dict]:
    out = []
    for n in names:
        name, typ = (n, "string") if isinstance(n, str) else n
        out.append({"field": name, "type": typ})
    return out


def text(key: str, markdown: str, width: int = GRID_COLUMNS, height: int = 2) -> dict:
    return {"key": key, "widgetType": "text", "name": key, "description": markdown, "w": width, "h": height,
            "viewMode": "chart", "chartConfig": {"chartType": "bar", "dimensionFields": [], "measureFields": [],
                                                 "chartOptions": {}},
            "query": {"sql": "", "namespace": ""}}


def widget(key: str, name: str, sql: str, chart: str = "table", x=(), y=(), width: int = 12, height: int = 8,
           description: str = "", options: dict | None = None) -> dict:
    """chart: table, bar, hbar, stacked, line, pie, bignumber, text."""
    opts: dict = {}
    chart_type = {"hbar": "bar", "stacked": "bar", "table": "bar"}.get(chart, chart)
    if chart_type in ("bar", "line"):
        opts = {"legend": {"visible": len(y) > 1, "positionY": "top", "positionX": "right"},
                "xAxis": {"visible": True, "labelVisible": False, "labelRotation": "auto"},
                "yAxis": {"visible": True, "labelVisible": False}}
        if chart == "hbar":
            opts["bar"] = {"isHorizontal": True}
        if chart == "stacked":
            opts["stacking"] = {"enabled": True}
    elif chart_type == "pie":
        opts = {"legend": {"visible": True, "positionY": "top", "positionX": "right"},
                "pie": {"labelVisible": True, "isDonut": True, "labelPosition": "outside"}}
    elif chart_type == "bignumber":
        opts = {"bignumber": {"showLabel": True, "customLabel": name, "displayAsPercentage": False, "prefix": "",
                              "suffix": "", "decimalPlaces": 0, "colorConditions": [],
                              "useCompactNotation": False}}
    elif chart_type == "text":
        opts = {"text": {"showLabel": True, "customLabel": name, "textColor": ""}}
    opts.update(options or {})
    # Every query is aggregated already, so a measure only has to carry its value through: "sum" over the
    # one row per dimension value (or the one row of a big number), "value" for a text tile. Without an
    # aggr the SQL Editor draws nothing (a big number shows 0).
    measures = [dict(m, aggr="value" if chart_type == "text" else "sum") for m in fields(*y)]
    return {"key": key, "name": name, "description": description, "w": width, "h": height,
            "viewMode": "table" if chart == "table" else "chart",
            "chartConfig": {"chartType": chart_type, "dimensionFields": fields(*x), "measureFields": measures,
                            "chartOptions": opts},
            "query": {"sql": sql.strip(), "namespace": "iomete_system_db"}}


def number(key: str, name: str, sql: str, column: str, width: int = 6, height: int = 3, decimals: int = 0,
           description: str = "", column_type: str = "bigint") -> dict:
    w = widget(key, name, sql, "bignumber", y=[(column, column_type)], width=width, height=height,
               description=description)
    w["chartConfig"]["chartOptions"]["bignumber"]["decimalPlaces"] = decimals
    return w


# ---------------------------------------------------------------------------
# The dashboard: the latest scan, and what to fix
# ---------------------------------------------------------------------------

# Console page of a compute: <cluster>/domains/<domain id>/computes/<compute id> (IOMETE 3.19 and 4).
LINK = "concat(cluster_uri, '/domains/', domain_id, '/computes/', compute_id)"
RUN = "r AS (SELECT * FROM {runs} WHERE status <> 'RUNNING' ORDER BY started_at DESC LIMIT 1)"

# One row per affected compute page, for the list of links. The SQL Editor draws table cells as plain
# text, so clickable links can only live in a markdown widget. This script fills it once from the
# latest scan; after that the scan job rewrites it on every run (SCAN_DASHBOARD_DOMAIN), which keeps
# the links as fresh as the tables.
LINKS_SQL = with_(LATEST, AFFECTED) + f"""
SELECT {LINK} AS link, compute_name, domain_name,
       concat_ws(', ', sort_array(collect_set(cluster))) AS clusters,
       max(compute_status) AS status, max({OWNER}) AS person,
       (SELECT max(date_format(started_at, 'yyyy-MM-dd HH:mm')) FROM {{runs}}
        WHERE run_id IN (SELECT run_id FROM latest)) AS scan
FROM affected GROUP BY 1, 2, 3
ORDER BY CASE WHEN max(compute_status) IN {RUNNING_STATES} THEN 0 ELSE 1 END, clusters, domain_name, compute_name"""

NO_LINKS = "**Computes to fix**\n\nThe scan job lists the affected computes here as links after its next run."


def scan_dashboard(links: str = NO_LINKS) -> dict:
    head = with_(LATEST, AFFECTED)
    run = with_(RUN)
    tiles = [
        number("scanned", "Computes scanned", run + "SELECT computes_scanned AS n FROM r", "n", width=5,
               column_type="int"),
        number("affected", "Computes with the setting",
               head + "SELECT count(DISTINCT cluster, compute_id) AS n FROM affected", "n", width=5),
        number("running", "Of those, running now", head +
               f"SELECT count(DISTINCT cluster, compute_id) AS n FROM affected WHERE compute_status IN {RUNNING_STATES}",
               "n", width=5),
        number("clusters_failed", "Clusters incomplete", run + "SELECT targets_failed AS n FROM r", "n",
               width=4, column_type="int"),
        widget("last_scan", "Latest scan", run +
               "SELECT concat(date_format(started_at, 'MM-dd HH:mm'), ' · ', status) AS v FROM r", "text", y=["v"],
               width=5, height=3),
    ]
    # Two panels share the row under the tiles: the link list gets the wider half, since it can be long.
    open_fix = text(LINKS_WIDGET, links, width=13, height=9)
    # One bar per cluster of the latest scan, also when nothing was found there: a cluster with no finding
    # shows on the axis with an empty bar, while "No data available" means there is no finished scan yet.
    # A cluster the scan could not read completely, or at all, gets a "* " in front of its name; the title
    # explains it. The marker is short and leads because the chart cuts axis labels at about 12 characters.
    per_cluster = widget("per_cluster", "With the setting, per cluster (* = scan incomplete)", with_(
        LATEST, AFFECTED,
        """clusters AS (SELECT t.name AS cluster, t.status
                  FROM {runs} r LATERAL VIEW explode(r.targets) x AS t
                  WHERE r.run_id IN (SELECT run_id FROM latest))""",
        f"""hits AS (SELECT cluster,
                     count(DISTINCT CASE WHEN compute_status IN {RUNNING_STATES} THEN compute_id END) AS running,
                     count(DISTINCT CASE WHEN compute_status NOT IN {RUNNING_STATES} THEN compute_id END)
                         AS not_running
              FROM affected GROUP BY cluster)""") + """
SELECT CASE WHEN c.status = 'OK' THEN c.cluster ELSE concat('* ', c.cluster) END AS cluster,
       coalesce(h.running, 0) AS running, coalesce(h.not_running, 0) AS not_running
FROM clusters c LEFT JOIN hits h ON h.cluster = c.cluster
ORDER BY c.cluster""", "stacked", x=["cluster"],
                         y=[("running", "bigint"), ("not_running", "bigint")], width=11, height=9,
                         options={"seriesColors": {"running": RED, "not_running": GREY}})

    # What the numbers above do not cover: clusters the latest scan could not reach, or could not read
    # completely, and why. When every cluster was scanned completely it says so in one row, so that an
    # empty panel ("No data available") only ever means there is no finished scan.
    not_covered = widget("not_covered", "Clusters with partial or no scan coverage", with_(
        LATEST,
        """clusters AS (SELECT t.name AS cluster, t.status, t.domains_scanned, t.computes_scanned, t.error
                  FROM {runs} r LATERAL VIEW explode(r.targets) x AS t
                  WHERE r.run_id IN (SELECT run_id FROM latest))""") + """
SELECT cluster, state, scanned, problem FROM (
  SELECT cluster,
         CASE WHEN error LIKE 'no response%' THEN 'unreachable'
              WHEN domains_scanned = 0 THEN 'not scanned'
              ELSE 'incomplete' END AS state,
         concat(domains_scanned, ' domains, ', computes_scanned, ' computes') AS scanned,
         substr(error, 1, 400) AS problem,
         CASE WHEN domains_scanned = 0 THEN 0 ELSE 1 END AS ord
  FROM clusters WHERE status <> 'OK'
  UNION ALL
  SELECT concat('all ', count(*), ' cluster(s)'), 'scanned completely',
         concat(sum(domains_scanned), ' domains, ', sum(computes_scanned), ' computes'), '', 2
  FROM clusters HAVING count(*) > 0 AND count(CASE WHEN status <> 'OK' THEN 1 END) = 0)
ORDER BY ord, cluster""", width=24, height=5)

    return {
        "file": DASHBOARD_FILE,
        "name": "Compute config scan",
        "description": "Computes that have the setting the scan job looks for, from its latest run",
        "hide_headers": True,
        "groups": [("Latest scan", [tiles, [open_fix, per_cluster], [not_covered]])],
    }


DASHBOARDS = (scan_dashboard,)
# Files earlier versions of this script installed in the same folder; removed on deploy.
OBSOLETE = (*FORMER_DASHBOARD_FILES, "spark-config-scan-health.dash")


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------


def build(spec: dict, compute: str, runs: str, findings: str, now: str | None = None,
          namespace: str = DEFAULT_DATABASE) -> dict:
    """The .dash document: widgets keyed by a stable id, laid out row by row inside each group."""
    now = now or datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    widgets: dict[str, dict] = {}
    groups = []
    for group_name, rows in spec["groups"]:
        ids = []
        y = 0
        for row in rows:
            x = 0
            if sum(w["w"] for w in row) > GRID_COLUMNS:
                raise ValueError(f"{spec['name']} / {group_name}: row wider than {GRID_COLUMNS} columns")
            for w in row:
                wid = str(uuid.uuid5(ID_NAMESPACE, f"{spec['file']}/{w['key']}"))
                body = {k: v for k, v in w.items() if k not in ("key", "w", "h")}
                if w.get("widgetType") != "text":
                    # namespace must be catalog.database: IOMETE 4 reads a bare "iomete_system_db" as a
                    # catalog and rejects the query (CATALOG_NOT_FOUND), shown as "Failed to execute query".
                    body["query"] = {"sql": body["query"]["sql"].format(runs=runs, findings=findings),
                                     "namespace": namespace}
                widgets[wid] = {"id": wid, **body,
                                "gridLayout": {"xLocation": x, "yLocation": y, "width": w["w"], "height": w["h"]},
                                "createdAt": now, "updatedAt": now}
                ids.append(wid)
                x += w["w"]
            y += max(w["h"] for w in row)
        groups.append({"id": str(uuid.uuid5(ID_NAMESPACE, f"{spec['file']}#{group_name}")), "name": group_name,
                       "collapsed": False, "hideHeader": bool(spec.get("hide_headers")), "widgetIds": ids})
    return {"version": 2, "name": spec["name"], "description": spec["description"], "computeId": compute,
            "widgets": widgets, "groups": groups}


def all_dashboards(compute: str, database: str, runs_table: str, findings_table: str,
                   links: str = NO_LINKS) -> list[tuple[str, dict]]:
    runs, findings = f"{database}.{runs_table}", f"{database}.{findings_table}"
    return [(spec["file"], build(spec, compute, runs, findings, namespace=database))
            for spec in (make(links) for make in DASHBOARDS)]


# ---------------------------------------------------------------------------
# IOMETE SQL workspace API (the calls the SQL Editor makes)
# ---------------------------------------------------------------------------


def fetch_rows(api: ApiClient, domain: str, compute: str, sql: str, namespace: str = DEFAULT_DATABASE,
               timeout: int = 300) -> list[dict]:
    """Rows of one statement (the v1 query API returns them on 3.19 and 4). Raises RuntimeError on failure."""
    base = f"/api/v1/domains/{quote(domain)}/sql/queries"
    qid = str(uuid.uuid4())
    try:
        started = api.post(f"{base}?limit=1000", {"queryId": qid, "clusterName": compute, "namespace": namespace,
                                                  "statement": sql})
        qid = (started or {}).get("queryId", qid)
        deadline = time.monotonic() + timeout
        while True:
            res = api.get(f"{base}/{qid}/result") or {}
            status = str(res.get("status") or "")
            if status in ("COMPLETED", "FINISHED", "SUCCEEDED"):
                return list(res.get("rows") or [])
            if status in ("FAILED", "ERROR", "CANCELLED", "CANCELED"):
                raise RuntimeError(str(res.get("message") or res)[:300])
            if time.monotonic() > deadline:
                raise RuntimeError(f"timed out after {timeout}s")
            time.sleep(2)
    except ApiError as exc:
        raise RuntimeError(error_detail(exc)) from None


def run_query(api: ApiClient, domain: str, compute: str, sql: str, timeout: int = 300,
              namespace: str = DEFAULT_DATABASE) -> tuple[bool, str]:
    """Run one statement the way the SQL Editor does. (ok, short result).

    IOMETE 4 dashboards submit to /api/v2/.../sql/queries, 3.19 only has v1; the two validate the
    namespace differently, so use v2 where it exists."""
    body = {"queryId": str(uuid.uuid4()), "clusterName": compute, "namespace": namespace, "statement": sql}
    qid, version = body["queryId"], "v2"
    try:
        try:
            started = api.post(f"/api/v2/domains/{quote(domain)}/sql/queries?limit=5", body)
        except ApiError as exc:
            if exc.status in (None, 400, 401, 403):
                raise
            version = "v1"  # no v2 endpoint on this release
            started = api.post(f"/api/v1/domains/{quote(domain)}/sql/queries?limit=5", body)
        base = f"/api/{version}/domains/{quote(domain)}/sql/queries"
        qid = (started or {}).get("queryId", qid)
        deadline = time.monotonic() + timeout
        while True:
            res = api.get(f"{base}/{qid}" + ("/result" if version == "v1" else "")) or {}
            status = str(res.get("status") or "")
            if status in ("COMPLETED", "FINISHED", "SUCCEEDED"):
                rows = res.get("rows") or []
                return True, f"{res.get('dataCount', len(rows))} row(s)" + (f", first: {rows[0]}" if rows else "")
            if status in ("FAILED", "ERROR", "CANCELLED", "CANCELED"):
                return False, str(res.get("message") or res)[:400]
            if time.monotonic() > deadline:
                return False, f"timed out after {timeout}s (status {status or 'unknown'})"
            time.sleep(2)
    except ApiError as exc:
        return False, error_detail(exc)


def active_compute(api: ApiClient, domain: str) -> str:
    computes = items_of(api.get(f"/api/v2/domains/{quote(domain)}/compute"))
    for c in computes:
        if c.get("driverStatus") == "ACTIVE" and not c.get("isDeleted"):
            return str(c.get("name"))
    return str(computes[0].get("name")) if computes else ""


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------


def registration_sql(database: str, domain: str, workspace: str, folder: str, runs_table: str) -> list[str]:
    """Statements that record where the dashboard is, in the database of the tables it reads.

    The scan job reads this table after every run and rewrites the link list of each dashboard in it.
    Without the row nothing would: the list is text in the dashboard file, and it would stay as installed."""
    table = f"{database}.{DASHBOARDS_TABLE}"
    # Under its name or one it had before: a reinstall replaces the row of the old file too.
    files = ", ".join(f"'{name}'" for name in (DASHBOARD_FILE, *FORMER_DASHBOARD_FILES))
    key = (f"domain = '{sql_text(domain)}' AND workspace = '{sql_text(workspace)}' AND folder = '{sql_text(folder)}' "
           f"AND file IN ({files}) AND runs_table = '{sql_text(runs_table)}'")
    values = ", ".join(f"'{sql_text(v)}'" for v in (domain, workspace, folder, DASHBOARD_FILE, runs_table))
    return [create_table_sql(table, DASHBOARD_COLUMNS, None),
            f"DELETE FROM {table} WHERE {key}",
            f"INSERT INTO {table} VALUES ({values}, current_timestamp())"]


def remove_installed(ws: Workspace, folder_name: str, where: str) -> list[str]:
    """Remove the dashboard file(s) from a workspace folder, and the folder when nothing else is in it.
    Returns what was removed, in words. Files of other people stay, and so does a folder that holds any."""
    folder = ws.find_folder(folder_name)
    if not folder:
        return []
    done = [f"removed {where}/{name}" for name in (DASHBOARD_FILE, *OBSOLETE) if ws.delete(folder, name)]
    folder = ws.find_folder(folder_name)
    if folder and not folder.get("worksheets") and not folder.get("folders"):
        # force=false: the API itself refuses if something appeared in the folder meanwhile.
        ws.api.request("DELETE", f"{ws.base}/folders/{folder['path']}?force=false&{ws.q}")
        done.append(f"removed the empty folder {where}")
    return done


def register(api: ApiClient, args: argparse.Namespace, compute: str) -> str | None:
    """Register the installed dashboard. Returns what went wrong, or None.

    An install into the default folder also takes the dashboard of a former folder off the list: its file is
    removed, and the job would warn about a registered dashboard that is gone after every run."""
    statements = registration_sql(args.database, args.domain, args.workspace, args.folder, args.runs_table)
    for former in FORMER_DASHBOARD_FOLDERS if args.folder == DASHBOARD_FOLDER else ():
        statements.append(registration_sql(args.database, args.domain, args.workspace, former, args.runs_table)[1])
    for sql in statements:
        ok, result = run_query(api, args.domain, compute, sql, namespace=args.database)
        if not ok:
            return f"{sql.split('(')[0].strip()[:60]}: {result}"
    return None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--envs", default="envs.csv", help="CSV with name,uri,token rows (default envs.csv)")
    p.add_argument("--host", help="name (from --envs) of the cluster whose SQL workspace gets the dashboards")
    p.add_argument("--domain", default="default", help="domain of the SQL workspace (default: default)")
    p.add_argument("--workspace", choices=sorted(WORKSPACES), default="shared",
                   help="shared (the domain's Shared workspace, default) or personal (My Workspace)")
    p.add_argument("--folder", default=DASHBOARD_FOLDER, help=f"folder in the workspace (default {DASHBOARD_FOLDER})")
    p.add_argument("--compute", help="compute the widgets run on (default: the first ACTIVE compute of --domain)")
    p.add_argument("--database", default=DEFAULT_DATABASE, help=f"database of the tables (default {DEFAULT_DATABASE})")
    p.add_argument("--runs-table", default=DEFAULT_RUNS)
    p.add_argument("--findings-table", default=DEFAULT_FINDINGS)
    p.add_argument("--check", action="store_true", help="run every widget's query once and report rows or errors")
    p.add_argument("--dry-run", action="store_true", help="do not install anything in the workspace")
    p.add_argument("--out", help="also write the .dash files to this folder")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification")
    p.add_argument("--ca-bundle", help="CA file to verify TLS against")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    api = None
    if args.host:
        try:
            envs = {t.name: t for t in load_targets_file(args.envs, require_token=False)}
        except (ValueError, OSError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        host = envs.get(args.host.lower())
        if not host or not host.token:
            print(f"error: no token for --host {args.host} in {args.envs}", file=sys.stderr)
            return 2
        api = ApiClient(host, insecure=args.insecure, ca_bundle=args.ca_bundle)
    elif not args.out:
        print("error: give --host to install or check, or --out to write the files", file=sys.stderr)
        return 2

    compute = args.compute or (active_compute(api, args.domain) if api else "")
    if not compute:
        print("error: no compute to run the widgets on; pass --compute", file=sys.stderr)
        return 2
    links = NO_LINKS
    if api:
        # Fill the clickable list from the latest scan now; the job keeps it current from then on.
        runs, findings = f"{args.database}.{args.runs_table}", f"{args.database}.{args.findings_table}"
        try:
            rows = fetch_rows(api, args.domain, compute, LINKS_SQL.format(runs=runs, findings=findings),
                              namespace=args.database)
            links = links_markdown(rows, str(rows[0].get("scan") or "") if rows else "")
            print(f"links: {len(rows)} affected compute page(s) from the latest scan")
        except RuntimeError as exc:
            print(f"warning: could not read the affected computes for the link list: {exc}", file=sys.stderr)
    dashboards = all_dashboards(compute, args.database, args.runs_table, args.findings_table, links)

    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        for name, doc in dashboards:
            (out / name).write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
            print(f"wrote {out / name} ({len(doc['widgets'])} widgets)")

    failed = 0
    if args.check and api:
        for name, doc in dashboards:
            for w in doc["widgets"].values():
                if w.get("widgetType") == "text":
                    continue
                ok, result = run_query(api, args.domain, compute, w["query"]["sql"],
                                       namespace=w["query"]["namespace"])
                failed += not ok
                print(f"{'ok  ' if ok else 'FAIL'} {name} / {w['name']}: {result}")

    if api and not args.dry_run:
        ws = Workspace(api, args.domain, WORKSPACES[args.workspace])
        try:
            folder = ws.ensure_folder(args.folder)
            for name, doc in dashboards:
                action = ws.save(folder, name, json.dumps(doc, indent=2))
                print(f"{action} {args.workspace}/{args.folder}/{name} ({len(doc['widgets'])} widgets, "
                      f"compute {compute})")
            for name in OBSOLETE:
                if ws.delete(folder, name):
                    print(f"removed {args.workspace}/{args.folder}/{name} (replaced by the single dashboard)")
        except (ApiError, RuntimeError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        problem = register(api, args, compute)
        if problem:
            # Installed, but nothing will rewrite its link list: say so as an error, not in passing.
            print(f"error: the dashboard is installed but could not be registered in {args.database}."
                  f"{DASHBOARDS_TABLE} ({problem}).\n       Its link list will NOT follow the scans. Fix the cause "
                  f"and run this again, or give the job the setting SCAN_DASHBOARD_DOMAIN={args.domain}"
                  + (f", SCAN_DASHBOARD_WORKSPACE={args.workspace}" if args.workspace != "shared" else "")
                  + (f", SCAN_DASHBOARD_FOLDER={args.folder}" if args.folder != DASHBOARD_FOLDER else ""), file=sys.stderr)
            return 1
        try:
            for former in FORMER_DASHBOARD_FOLDERS if args.folder == DASHBOARD_FOLDER else ():
                for line in remove_installed(ws, former, f"{args.workspace}/{former}"):
                    print(f"{line} (the dashboard is in {args.workspace}/{args.folder} now)")
        except (ApiError, RuntimeError) as exc:
            print(f"error: the dashboard is installed in {args.workspace}/{args.folder}, but the one in the former "
                  f"folder could not be removed: {exc}", file=sys.stderr)
            return 1
        print(f"registered in {args.database}.{DASHBOARDS_TABLE}: the scan job that writes {args.database}."
              f"{args.runs_table} rewrites the link list after every run")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
