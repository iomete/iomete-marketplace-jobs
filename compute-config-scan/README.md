# Compute config scan

A Spark job that finds every **compute** whose Spark configuration has a setting you name, across every
IOMETE cluster you list, and keeps track of it: what it found goes into Iceberg tables, a dashboard in the
SQL Editor shows the latest scan, and a report by mail or in Microsoft Teams says what is new, what is fixed
and what is still open.

The setting is yours to choose. `SCAN_KEY` is the config key and `SCAN_VALUE` the value, both as
case-insensitive patterns (`*`, `?`). Some examples:

| Looking for | `SCAN_KEY` | `SCAN_VALUE` |
| --- | --- | --- |
| computes that log at DEBUG level | `spark.log.level` | `DEBUG` |
| computes with speculative execution switched on | `spark.speculation` | `true` |
| computes that set any shuffle option at all | `spark.shuffle.*` | *(empty: any value)* |

The first one is what the job was written for: a compute left at DEBUG level writes far more to its
driver log than anyone meant it to, and what a DEBUG log holds can include sensitive values.

The job runs inside one IOMETE cluster and reaches that cluster and the others over their REST APIs. It
reads only, with one exception: it rewrites the link list of its own dashboard file after each run. It never
changes a compute, never reads a secret's value, and masks the values of keys that look like credentials
before it logs or stores them.

- **Image**: `iomete/compute-config-scan`, version in [`VERSION`](VERSION)
- **Main application file**: `local:///app/spark_config_scan.py` (Python)

## What it looks at

For every domain of every target cluster:

| Where | Detail |
| --- | --- |
| the domain's Global Spark Settings | a match here applies to every compute of the domain that does not set the key itself |
| each live compute | `sparkConf`, `envVars`, `javaOptions` (`-Dkey=value`) and the **keys** of `sparkConfSecrets` / `envSecrets`. Deleted computes are skipped |

A compute's own `sparkConf` value wins over the domain's. A secret whose key matches counts as a finding,
because its value cannot be read through the API and may be the one you look for.

For each compute with the setting the job records who to talk to (who created and last changed it, their
emails when the user list is readable, and the domain owners), the keys of the secrets the compute
references, and its plain config keys that look like credentials.

## Deploying

Create the job from the **Marketplace** card, or by hand with the values of
[`job-template.json`](job-template.json): the image, the main application file above, application type
Python. Then fill in its environment variables. A daily schedule is the usual choice; one driver is enough,
since Spark only writes the tables.

**Tokens.** The job needs an access token of an **admin** user of each cluster it scans, as the environment
variable `SCAN_TOKEN_<NAME>`, where `<NAME>` is the cluster's name from `SCAN_TARGETS` in upper case with
every other character replaced by `_` (`dev_east-1` becomes `SCAN_TOKEN_DEV_EAST_1`). Do not type a token
into the job as a plain value. Create a secret of that name in the job's domain (domain → Settings →
Secrets) and add it to the job under **Environment variables → from secret**. On IOMETE 3.19.x that needs
Secrets V2, which is off by default there (Helm value `features.secretsV2.enabled`): without it the secret
resolves to nothing and the job stops because the token is not set. With a token that is not an admin's,
the scan can miss computes without any error, because the job sees only the computes the token's user may
view; the domains it may not read are skipped and their cluster is reported as not scanned completely.
The token goes to the address in `SCAN_TARGETS` and nowhere else: the job follows no redirect and reports
one as that cluster's error, so give each cluster the address that answers itself.

**Its own cluster.** Name the cluster the job runs in with `SCAN_SOURCE_CLUSTER`, and list it in
`SCAN_TARGETS`. From inside the cluster the console's public address is often not reachable; use the
in-cluster gateway instead (`http://iom-gateway.<namespace>.svc.cluster.local`) and give the public address
in `SCAN_CONSOLE_URIS`, so that the links people click still open.

## Settings (environment variables of the job)

| Variable | Meaning |
| --- | --- |
| `SCAN_TARGETS` | `name=uri` per cluster to scan, separated by comma, semicolon or newline. Required |
| `SCAN_TOKEN_<NAME>` | admin access token of each target, from a domain secret. Required |
| `SCAN_KEY` | config key to look for, case-insensitive pattern, e.g. `spark.log.level`. Required |
| `SCAN_VALUE` | only values matching this case-insensitive pattern, e.g. `DEBUG`. Empty or not set: any value |
| `SCAN_TITLE` | what the report mail, the Teams card and the Spark application are called. Default `Compute config scan`. Give each deployment its own when several run |
| `SCAN_SOURCE_CLUSTER` | name of the cluster the job runs in. Needed for the dashboard's link list and the report mail, which go through that cluster's API |
| `SCAN_CONSOLE_URIS` | `name=uri` per target whose console people open at another address than the one in `SCAN_TARGETS` |
| `SCAN_DATABASE` | where the tables live. Default `spark_catalog.iomete_system_db` |
| `SCAN_RUNS_TABLE`, `SCAN_FINDINGS_TABLE`, `SCAN_CHANGES_TABLE` | table names. Defaults `spark_config_scan_runs`, `spark_config_scan_findings`, `spark_config_scan_changes` |
| `SCAN_EMAIL_TO` | addresses, comma separated: mail the report there (see Reports) |
| `SCAN_SMTP_PASSWORD` | password of the cluster's mail integration, when that requires a login. From a domain secret |
| `SCAN_TEAMS_WEBHOOK` | URL of a Workflows webhook of a Teams channel: post the report there. From a domain secret, because whoever has the URL can post to the channel |
| `SCAN_WORKERS` | concurrent compute reads per target on releases that list computes without their config. Default 8, at most 32 |
| `SCAN_TIMEOUT` | seconds one request may take. Default 60 |
| `SCAN_INSECURE` / `SCAN_CA_BUNDLE` | `1` skips TLS verification / a CA file to verify against instead |
| `SCAN_DASHBOARD_DOMAIN` | normally not needed, see Dashboard. With `SCAN_DASHBOARD_WORKSPACE` and `SCAN_DASHBOARD_FOLDER` it names one more dashboard to keep up to date |
| `SCAN_AUDIT_WAIT_SECONDS` | seconds the job waits before it exits, so that the Spark image's audit plugin can write the audit of the job's own SQL. Default 10, `0` turns it off |

**More than one setting.** One deployment looks for one setting. To look for another, deploy the job a
second time with its own `SCAN_KEY`, its own `SCAN_TITLE` and **its own tables** (`SCAN_RUNS_TABLE`,
`SCAN_FINDINGS_TABLE`, `SCAN_CHANGES_TABLE`, or another `SCAN_DATABASE`). Two deployments that share tables
would each take the other's last run for its own and report its computes as fixed. The same happens when
`SCAN_KEY` or `SCAN_VALUE` of an existing deployment is changed, so give it new tables too, and install its
dashboard again with the new table names (see Dashboard): the installed one keeps reading the old tables.

## Tables

Created on the first run in `SCAN_DATABASE` (Iceberg, partitioned by day). Every column has a comment;
`DESCRIBE TABLE EXTENDED` shows them.

| Table | One row per |
| --- | --- |
| `spark_config_scan_runs` | run: when, what was looked for, status, and per cluster how much was scanned and why it is incomplete, if it is |
| `spark_config_scan_findings` | place a compute gets the setting from (and one per domain whose Global Spark Settings carry it): who owns it, where the key sits, its value |
| `spark_config_scan_changes` | compute and per cluster, each run against the last one. `is_open` says whether it still needs attention and `open_since` since when; `change` is `WORSE` (for example a compute that has the setting now), `BETTER` (for example fixed), `SAME`, or `NEW` (no earlier scan to compare with) |
| `spark_config_scan_dashboards` | installed dashboard, so that the job knows which link lists to rewrite |

A run is `SUCCEEDED`, `PARTIAL` (a cluster was not scanned completely; what was read is recorded) or
`FAILED` (nothing could be read). A compute stays open until a run reads its domain and no longer finds the
setting there: what a run could not look at is carried over as not rechecked, never reported as fixed.

## Dashboard

`deploy_dashboards.py` installs a dashboard over the tables in a domain's SQL Editor (Worksheets → Shared →
`compute-config-scan`): the numbers of the latest scan, a clickable link to each compute with the setting,
a bar per cluster, and the clusters the scan did not cover.

```bash
cp envs.example.csv envs.csv        # name, console address and an access token of the cluster
python deploy_dashboards.py --envs envs.csv --host my_cluster --domain <domain> --compute <running-compute>
```

The installer registers the dashboard in `spark_config_scan_dashboards`, and from then on the job rewrites
its link list after every run, so the links always match the numbers. `--check` also runs each panel's
query once; `--out <folder>` only writes the file; `--database`, `--runs-table` and `--findings-table` match
a job that does not use the default tables, and a second dashboard in the same domain needs `--folder` with
a new name, or it replaces the first one. Change the dashboard in `deploy_dashboards.py`, not in the
editor: a file in the Shared workspace is replaced on every install.

## Reports

With `SCAN_EMAIL_TO`, `SCAN_TEAMS_WEBHOOK` or both, the job sends a short report after every run **that
leaves something open**: a compute with the setting, or a cluster that was not scanned completely. A run
that leaves nothing open is silent. The report is laid out like a dashboard card: what is new against the
last run, what is fixed, what is still open, how many of those are running, a row per compute with a link
and its owner, and a box per cluster that is not covered, with the cluster's own error text.

- **Mail** goes through the mail integration of the job's own cluster (Admin Console → Email Config), so
  only the addresses are set on the job. When that integration requires a login, the job needs its password
  as `SCAN_SMTP_PASSWORD`, because IOMETE never hands it out.
- **Teams** takes the report through a Workflows webhook of the channel ("When a Teams webhook request is
  received").

A report shows the `SCAN_KEY` and `SCAN_VALUE` it searched for, so never put a credential into
`SCAN_VALUE`. It holds no other config value, no secret and no token. A report that is due and cannot be
sent makes the run fail, since silence means that nothing is open.

## On a laptop

The scan itself needs no Spark. This prints what a run would find and writes nothing:

```bash
SCAN_TARGETS="my_cluster=https://console.my-cluster.example.com" SCAN_TOKEN_MY_CLUSTER=<admin-token> \
    python spark_config_scan.py --print --key spark.log.level --value DEBUG
```

## Development

```bash
pip install -r requirements-dev.txt
make test            # an in-memory IOMETE API and a fake Spark session: no network, no PySpark
make docker-build
```

`spark_config_scan.py` is one file on purpose and uses the standard library only; PySpark is imported when
the tables are written. To release, raise the version in `VERSION` and `__version__` in the script together
(a test keeps them equal) and merge; see the [repo README](../README.md).
