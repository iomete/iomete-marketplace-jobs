"""The report mail: what it says after a first scan, after changes, when things fail, and how it is sent."""

from datetime import datetime, timedelta, timezone

import pytest

import spark_config_scan as scan
from smtp_sink import Sink
from test_spark_config_scan import FakeApi, FakeCluster, FakeSpark, env_for, seed

MAIL = {"SCAN_EMAIL_TO": "team@example.com, lead@example.com"}
# What IOMETE's API returns for Admin Console -> Email Config (the fake masks the password, like IOMETE).
INTEGRATION = {"host": "mail.example.com", "port": 587, "security": "STARTTLS", "authRequired": False,
               "username": None, "defaultSenderEmail": "noreply@example.com", "defaultSenderName": "IOMETE"}


class Scans:
    """Runs the job a day apart against the same fake clusters and fake tables; keeps the mails."""

    def __init__(self, monkeypatch, *names):
        self.clusters = {n: FakeCluster() for n in names}
        self.clusters[names[0]].mail = dict(INTEGRATION)     # the job runs in the first cluster
        self.servers: list = []
        self.spark = FakeSpark()
        self.mails: list = []
        self.posts: list = []       # what was posted to Teams (SCAN_TEAMS_WEBHOOK)
        self.day = datetime(2026, 12, 14, 6, 0, tzinfo=timezone.utc)
        monkeypatch.setattr(scan, "now", lambda: self.day)

    def run(self, mailer=None, spark=None, poster=None, **extra) -> int:
        self.day += timedelta(days=1)
        def keep(server, message):
            self.servers.append(server)
            self.mails.append(message)
        env = env_for(*self.clusters, SCAN_SOURCE_CLUSTER=next(iter(self.clusters)), **MAIL, **extra)
        return scan.main([], env=env, spark_factory=lambda: spark or self.spark,
                         api_factory=lambda t: FakeApi(t, self.clusters[t.name]), mailer=mailer or keep,
                         poster=poster or (lambda message: self.posts.append(message) or "teams.example"))

    def text(self, n=-1) -> str:
        return self.mails[n].get_body(("plain",)).get_content()

    def html(self, n=-1) -> str:
        return self.mails[n].get_body(("html",)).get_content()


SUBJECT = "Compute config scan"      # always the same: the numbers are in the mail, not in its subject


def numbers(text: str) -> str:
    """The line of the plain-text mail that the HTML part shows as tiles."""
    return text.split("\n")[3]


def rows(text: str) -> dict:
    """The compute table of the plain-text mail: {(compute, cluster): (status, the line under the name)}."""
    out, lines = {}, text.split("\n")
    for i, line in enumerate(lines):
        status, _, rest = line.partition(" ")
        if status in ("NEW", "STARTED", "FIXED", "OPEN") and " · " in rest:
            compute, _, cluster, _ = rest.strip().split(" · ")
            under = lines[i + 1].strip()
            out[compute, cluster] = (status, "" if under.startswith("http") else under)
    return out


def box(text: str, title: str) -> str:
    """The lines of one box of the plain-text mail: a cluster that was not scanned completely, or is again."""
    lines = text.split("\n")
    start = next(i for i, line in enumerate(lines) if line[2:].startswith(title) and line[:2] in ("! ", "- "))
    end = next((i for i in range(start + 1, len(lines)) if not lines[i]), len(lines))
    return "\n".join(lines[start:end])


CHANGES = "spark_catalog.iomete_system_db.spark_config_scan_changes"


def status_of(cluster: FakeCluster, domain: str, compute: str, status: str) -> None:
    next(c for c in cluster.computes[domain] if c["id"] == compute)["driverStatus"] = status


def recorded(s: "Scans", scope: str = "compute") -> dict:
    """What the latest run wrote to the changes table: {name: (change, is_open, detail)}."""
    names = [c[0] for c in scan.CHANGE_COLUMNS]
    rows = [dict(zip(names, r)) for r in s.spark.tables[CHANGES]]
    last = max(rows, key=lambda r: r["scanned_at"])["run_id"]
    return {(r["compute_name"] if scope == "compute" else r["cluster"]): (r["change"], r["is_open"], r["detail"])
            for r in rows if r["run_id"] == last and r["scope"] == scope}


def test_the_first_run_has_nothing_to_compare_with_so_everything_is_new(monkeypatch):
    s = Scans(monkeypatch, "a2")
    seed(s.clusters["a2"])
    assert s.run() == scan.EXIT_OK
    mail = s.mails[0]
    assert mail["To"] == "team@example.com, lead@example.com" and mail["From"] == "IOMETE <noreply@example.com>"
    # Where to send and as whom comes from IOMETE's mail integration of the job's own cluster.
    server = s.servers[0]
    assert (server.host, server.port, server.security, server.user) == ("mail.example.com", 587, "STARTTLS", "")
    assert mail["Subject"] == SUBJECT
    text = s.text()
    # Laid out like a dashboard card: title and status, what and when, the numbers, the table, the totals.
    assert text.startswith("Compute config scan · SUCCEEDED\n"
                           "spark.log.level=DEBUG · Dec 15, 06:00 UTC · first run\n\n"
                           "4 new · 0 fixed · 0 still open · 1 running\n")
    assert text.endswith("\n1 cluster · 6 computes · 2 domains scanned\n")
    assert ("NEW      c-inherits · Domain One · a2 · bob@example.com\n"
            "         Running\n"
            "         https://a2.example.com/domains/d1/computes/c-inherits\n") in text
    # Without a last run everything it found is new, the running one first.
    assert rows(text) == {("c-inherits", "a2"): ("NEW", "Running"), ("c-own-debug", "a2"): ("NEW", "Stopped"),
                          ("c-javaopt", "a2"): ("NEW", "Stopped"), ("c-envvar", "a2"): ("NEW", "Stopped")}
    assert next(iter(rows(text))) == ("c-inherits", "a2")
    # The mail carries names and links, never a config value, a secret or a token.
    whole = mail.as_string()
    assert "s3cret" not in whole and "AKIA" not in whole and "token-a2" not in whole
    html = s.html()
    assert '<a href="https://a2.example.com/domains/d1/computes/c-inherits" style=' in html and ">c-inherits</a>" in html
    assert '<a href="mailto:bob@example.com" ' in html and ">bob</a>" in html      # the owner, by name
    # The subject never changes, so the numbers are also the line a mail client shows next to it.
    assert html.startswith('<div style="display:none') and "SUCCEEDED · 4 new · 0 fixed" in html.split("</div>")[0]
    for label in ("New", "Fixed", "Still open", "Running", "Status", "Compute", "Owner", "first run"):
        assert label in html
    # The same answers are in the changes table, which the next run compares with.
    assert recorded(s) == {name: ("NEW", True, None) for name in ("c-inherits", "c-own-debug", "c-javaopt", "c-envvar")}
    assert recorded(s, "cluster") == {"a2": ("NEW", False, "scanned completely")}
    assert all(len(row) == len(scan.CHANGE_COLUMNS) for row in s.spark.tables[CHANGES])


def test_a_later_run_says_what_is_worse_better_and_the_same(monkeypatch):
    s = Scans(monkeypatch, "a2")
    a2 = s.clusters["a2"]
    seed(a2)
    s.run()
    a2.computes["d2"] = [c for c in a2.computes["d2"] if c["id"] != "c-envvar"]        # deleted
    next(c for c in a2.computes["d2"] if c["id"] == "c-javaopt")["sparkConfig"] = {}    # fixed
    a2.add_compute("d2", "c-fresh", {"spark.log.level": "DEBUG"}, status="ACTIVE")      # has the setting now
    status_of(a2, "d1", "c-own-debug", "ACTIVE")                                        # had it, was off, runs now
    assert s.run() == scan.EXIT_OK
    assert s.mails[1]["Subject"] == SUBJECT
    text = s.text()
    assert text.split("\n")[1] == "spark.log.level=DEBUG · Dec 16, 06:00 UTC · vs Dec 15, 06:00"
    # Worse than the last run counts as new, better as fixed, the same as still open.
    assert numbers(text) == "2 new · 2 fixed · 1 still open · 3 running"
    assert rows(text) == {("c-own-debug", "a2"): ("STARTED", "Running · open since Dec 15"),
                          ("c-fresh", "a2"): ("NEW", "Running"),
                          ("c-envvar", "a2"): ("FIXED", ""), ("c-javaopt", "a2"): ("FIXED", ""),
                          ("c-inherits", "a2"): ("OPEN", "Running · open since Dec 15")}
    # Every compute is one row with one status: what needs attention first, what is unchanged last.
    assert [status for status, _ in rows(text).values()] == ["STARTED", "NEW", "FIXED", "FIXED", "OPEN"]
    assert text.count("c-own-debug") == 2    # its row and its link
    html = s.html()
    assert html.index(">c-own-debug</a>") < html.index(">c-envvar</a>") < html.index(">c-inherits</a>")
    for shown in ("Started</span>", "New</span>", "Fixed</span>", "Open</span>", "vs Dec 15, 06:00", ">c-fresh</a>"):
        assert shown in html
    assert recorded(s) == {"c-fresh": ("WORSE", True, "has the setting now"),
                           "c-own-debug": ("WORSE", True, "started since the last run"),
                           "c-envvar": ("BETTER", False, "the setting is gone or the compute was deleted"),
                           "c-javaopt": ("BETTER", False, "the setting is gone or the compute was deleted"),
                           "c-inherits": ("SAME", True, None)}

    # Nothing changed: the mail still goes out, with zeros for new and fixed.
    status_of(a2, "d1", "c-own-debug", "STOPPED")       # off again is not a fix: the setting is still there
    s.run()
    text = s.text()
    assert numbers(text) == "0 new · 0 fixed · 3 still open · 2 running"
    assert rows(text) == {("c-inherits", "a2"): ("OPEN", "Running · open since Dec 15"),
                          ("c-fresh", "a2"): ("OPEN", "Running · open since Dec 16"),
                          ("c-own-debug", "a2"): ("OPEN", "Stopped since the last run · open since Dec 15")}
    # What was resolved in the last run is closed: it is not carried into this one.
    assert set(recorded(s)) == {"c-fresh", "c-own-debug", "c-inherits"}


def test_an_unreachable_cluster_is_worse_once_then_the_same_and_never_resolved_or_all_new(monkeypatch):
    s = Scans(monkeypatch, "a2", "dev")
    seed(s.clusters["a2"])
    seed(s.clusters["dev"])
    s.run()
    s.clusters["dev"].down = True
    assert s.run() == scan.EXIT_OK      # PARTIAL
    text = s.text()
    assert text.startswith("Compute config scan · PARTIAL\n")
    assert numbers(text) == "1 new · 0 fixed · 8 still open · 1 running"
    assert box(text, "Unreachable · dev") == ("! Unreachable · dev (it was scanned completely in the last run)\n"
                                              "  no response: connection refused")
    # What the last run found there is not fixed: it is still open as far as anybody knows, and says so.
    table = rows(text)
    assert [k for k, v in table.items() if v == ("OPEN", "Not rechecked · open since Dec 15")] == [
        ("c-inherits", "dev"), ("c-own-debug", "dev"), ("c-envvar", "dev"), ("c-javaopt", "dev")]
    assert table["c-inherits", "a2"] == ("OPEN", "Running · open since Dec 15") and len(table) == 8

    # Still down: that is no longer worse, it is the same, and what was open there stays open.
    s.run()
    text = s.text()
    assert numbers(text) == "0 new · 0 fixed · 9 still open · 1 running"
    assert box(text, "Unreachable · dev") == ("! Unreachable · dev (open since Dec 16)\n"
                                              "  no response: connection refused")
    assert list(rows(text).values()).count(("OPEN", "Not rechecked · open since Dec 15")) == 4

    # dev is back with one compute fixed. Its other three are the same, not new: they were carried over.
    dev = s.clusters["dev"]
    dev.down = False
    next(c for c in dev.computes["d2"] if c["id"] == "c-javaopt")["sparkConfig"] = {}
    s.run()
    text = s.text()
    assert text.split("\n")[1].endswith("· vs Dec 17, 06:00")
    assert numbers(text) == "0 new · 2 fixed · 7 still open · 2 running"
    assert box(text, "Scanned completely now · dev") == "- Scanned completely now · dev"
    table = rows(text)
    assert table["c-javaopt", "dev"] == ("FIXED", "") and table["c-envvar", "dev"] == ("OPEN", "Stopped · open since Dec 15")
    assert "NEW" not in {status for status, _ in table.values()}


def test_new_is_what_no_earlier_run_can_be_compared_with(monkeypatch):
    s = Scans(monkeypatch, "a2", "dev")
    seed(s.clusters["a2"])
    seed(s.clusters["dev"])
    s.clusters["dev"].down = True       # dev has never been read
    s.run()
    assert numbers(s.text()) == "5 new · 0 fixed · 0 still open · 1 running"       # four computes and the cluster
    assert box(s.text(), "Unreachable · dev") == "! Unreachable · dev\n  no response: connection refused"
    s.run()
    assert box(s.text(), "Unreachable · dev").startswith("! Unreachable · dev (open since Dec 15)\n")

    # dev answers for the first time and a third cluster joins the list: neither has a last run, so what is
    # found there is new, not worse.
    s.clusters["dev"].down = False
    s.clusters["r5"] = FakeCluster()
    seed(s.clusters["r5"])
    s.run()
    text = s.text()
    assert numbers(text) == "8 new · 1 fixed · 4 still open · 3 running"
    assert box(text, "Scanned completely now · dev") == "- Scanned completely now · dev"
    # A cluster that joins and is read completely is said, not counted: nothing is wrong with it.
    assert box(text, "First scan · r5") == "- First scan · r5\n  6 computes read in 2 domains"
    new = [k for k, (status, _) in rows(text).items() if status == "NEW"]
    assert len(new) == 8 and {cluster for _, cluster in new} == {"dev", "r5"}
    assert {status for (_, cluster), (status, _) in rows(text).items() if cluster == "a2"} == {"OPEN"}

    # From the next run on they are compared like the others.
    s.run()
    assert numbers(s.text()) == "0 new · 0 fixed · 12 still open · 3 running"


def test_a_cluster_that_is_never_read_completely_is_still_compared(monkeypatch):
    """Like a cluster with domains that even an admin token may not read: every run of it is incomplete."""
    s = Scans(monkeypatch, "a2")
    a2 = s.clusters["a2"]
    seed(a2)
    a2.forbidden = {"d2"}
    assert s.run() == scan.EXIT_OK      # the only cluster is incomplete, but it was read: PARTIAL, not FAILED
    assert s.text().startswith("Compute config scan · PARTIAL\n")
    assert numbers(s.text()) == "3 new · 0 fixed · 0 still open · 1 running"       # two computes and the cluster
    # The mail gives the error of every resource that could not be read, as the cluster answered it.
    assert box(s.text(), "Scan incomplete · a2") == ("! Scan incomplete · a2\n"
                                                     "  2 resources unreadable · 3 computes read in 1 domain\n"
                                                     "  d2 Global Spark Settings: HTTP 403: Authorization failed\n"
                                                     "  d2 compute list: HTTP 403: Authorization failed")
    assert "2 resources unreadable" in s.html()
    assert "<br>d2 Global Spark Settings: HTTP 403: Authorization failed<br>d2 compute list: HTTP 403: " in s.html()
    # The changes table keeps its short form: the kind of error and the HTTP status.
    line = "incomplete (1 domain, 3 computes read): 2 resources not readable, the first: d2 Global Spark Settings: HTTP 403"
    assert recorded(s, "cluster")["a2"] == ("NEW", True, line)
    assert scan.brief('HTTP 401: {"errorMessage":"token of bob@example.com"}') == "HTTP 401"
    assert scan.brief("no response: connection refused") == "no response: connection refused"

    # fixed: its own value now overrides the DEBUG its domain hands down
    next(c for c in a2.computes["d1"] if c["id"] == "c-own-debug")["sparkConfig"] = {"sparkConf": {"spark.log.level": "INFO"}}
    assert s.run() == scan.EXIT_OK
    text = s.text()
    assert numbers(text) == "0 new · 1 fixed · 2 still open · 1 running"
    assert rows(text) == {("c-own-debug", "a2"): ("FIXED", ""),
                          ("c-inherits", "a2"): ("OPEN", "Running · open since Dec 15")}
    assert box(text, "Scan incomplete · a2").startswith("! Scan incomplete · a2 (open since Dec 15)\n")

    # A domain that cannot be read for one run: what was open there is carried over, not resolved ...
    a2.forbidden = {"d1", "d2"}
    s.run()
    assert recorded(s)["c-inherits"] == ("SAME", True, "not rechecked")
    assert rows(s.text()) == {("c-inherits", "a2"): ("OPEN", "Not rechecked · open since Dec 15")}
    # ... and it is the same again when the domain is back, not new and not worse.
    a2.forbidden = {"d2"}
    s.run()
    assert recorded(s) == {"c-inherits": ("SAME", True, None)}
    assert numbers(s.text()) == "0 new · 0 fixed · 2 still open · 1 running"
    assert rows(s.text()) == {("c-inherits", "a2"): ("OPEN", "Running · open since Dec 15")}

    # The unreadable domain opens up: the cluster is better, and what shows up there is worse, because the
    # scan cannot know how long it has been there.
    a2.forbidden = set()
    s.run()
    assert numbers(s.text()) == "2 new · 1 fixed · 1 still open · 1 running"
    assert recorded(s, "cluster") == {"a2": ("BETTER", False, "scanned completely")}
    assert [status for status, _ in rows(s.text()).values()] == ["NEW", "NEW", "OPEN"]
    assert {r[0] for r in recorded(s).values()} == {"WORSE", "SAME"}      # the table keeps the exact answer


def a_previous_row(**values) -> dict:
    day = datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc)
    row = dict.fromkeys((c[0] for c in scan.CHANGE_COLUMNS), None)
    row.update(run_id="r1", scanned_at=day, change="SAME", is_open=True, open_since=day, last_seen=day,
               cluster_uri="https://x")
    row.update(values)
    return row


def compute_row(cluster: str, compute: str, **values) -> dict:
    return a_previous_row(scope="compute", cluster=cluster, domain_id="d1", domain_name="Domain One",
                          compute_id=compute, compute_name=compute, compute_status="STOPPED", **values)


def test_compare_carries_over_what_a_run_could_not_look_at():
    day = lambda n: datetime(2026, 12, n, 6, 0, tzinfo=timezone.utc)
    run = scan.Run("r2", day(16), "ok", "spark.log.level", "DEBUG")
    run.finish([scan.TargetResult("ok", "https://ok"),
                # broke off half way: one domain was read, and nobody knows which computes it did not get to
                scan.TargetResult("cut", "https://cut", status="FAILED", domains_scanned=1, unread=None),
                scan.TargetResult("lost", "https://lost", status="FAILED", unread=None),
                scan.TargetResult("back", "https://back"),
                scan.TargetResult("added", "https://added", status="FAILED", unread=None)])
    previous = [a_previous_row(scope="cluster", cluster="ok", is_open=False, open_since=None),
                a_previous_row(scope="cluster", cluster="cut", is_open=False, open_since=None),
                a_previous_row(scope="cluster", cluster="lost", is_open=True, open_since=day(12), last_seen=day(11)),
                a_previous_row(scope="cluster", cluster="back", is_open=True, open_since=day(12), last_seen=None),
                a_previous_row(scope="cluster", cluster="dropped", is_open=True),
                compute_row("ok", "c-fixed"), compute_row("cut", "c-unknown", open_since=day(10)),
                compute_row("dropped", "c-forgotten"),
                compute_row("ok", "c-closed", is_open=False, change="BETTER")]
    result = scan.compare(run, previous)
    assert result.previous_at == day(15)
    assert all(set(r) == {c[0] for c in scan.CHANGE_COLUMNS} and r["run_id"] == "r2" and r["compared_run_id"] == "r1"
               for r in result.rows)
    clusters = {r["cluster"]: r for r in result.rows if r["scope"] == "cluster"}
    assert {c: (r["change"], r["is_open"]) for c, r in clusters.items()} == {
        "ok": ("SAME", False), "cut": ("WORSE", True), "lost": ("SAME", True), "back": ("BETTER", False),
        "added": ("NEW", True)}
    # A cluster off the target list is forgotten, with what was open on it.
    assert "dropped" not in clusters and "c-forgotten" not in {r["compute_name"] for r in result.rows}
    assert clusters["cut"]["open_since"] == day(16) and clusters["cut"]["last_seen"] == day(16)    # read in part
    assert clusters["lost"]["open_since"] == day(12) and clusters["lost"]["last_seen"] == day(11)  # still not read
    assert clusters["ok"]["open_since"] is None
    computes = {r["compute_name"]: r for r in result.rows if r["scope"] == "compute"}
    assert set(computes) == {"c-fixed", "c-unknown"}        # a row that was closed is not carried
    assert (computes["c-fixed"]["change"], computes["c-fixed"]["is_open"]) == ("BETTER", False)
    unknown = computes["c-unknown"]
    assert (unknown["change"], unknown["is_open"], unknown["detail"]) == ("SAME", True, "not rechecked")
    assert unknown["open_since"] == day(10) and unknown["last_seen"] == day(15) and unknown["scanned_at"] == day(16)


def test_a_failed_run_still_mails_as_long_as_the_jobs_own_cluster_answers(monkeypatch):
    s = Scans(monkeypatch, "a2")
    seed(s.clusters["a2"])
    s.clusters["a2"].forbidden = {"d1", "d2"}       # a token that may read no domain: nothing is scanned
    assert s.run() == scan.EXIT_PROBLEMS
    assert s.mails[0]["Subject"] == SUBJECT
    text = s.text()
    assert text.startswith("Compute config scan · FAILED\n") and "! No cluster could be read." in text
    assert "Nothing is known about the computes from this run." in text and rows(text) == {}
    assert box(text, "Not scanned · a2").split("\n")[:3] == [
        "! Not scanned · a2", "  4 resources unreadable", "  d1 Global Spark Settings: HTTP 403: Authorization failed"]

    # The mail server is read from the job's own cluster. If that cluster rejects the token, there is
    # nothing to send through: the job fails and says so in its log.
    s.clusters["a2"].unauthorized = True
    assert s.run() == scan.EXIT_PROBLEMS and len(s.mails) == 1


def test_mail_problems_fail_the_job_and_table_problems_are_mailed(monkeypatch):
    s = Scans(monkeypatch, "a2")
    seed(s.clusters["a2"])

    def broken(server, message):
        raise OSError("connection refused")
    assert s.run(mailer=broken) == scan.EXIT_PROBLEMS
    assert len(s.spark.tables["spark_catalog.iomete_system_db.spark_config_scan_findings"]) == 5

    # The comparison cannot be read: the mail goes out without it, and the job fails, because the next run
    # would compare with an older one.
    unreadable = FakeSpark(fail_compare=True)
    assert s.run(spark=unreadable) == scan.EXIT_PROBLEMS
    assert CHANGES not in unreadable.tables or unreadable.tables[CHANGES] == []
    assert "No comparison with the last run is available" in s.text()
    assert numbers(s.text()) == "4 with the setting · 1 running"      # what it found, without new or fixed
    assert [status for status, _ in rows(s.text()).values()] == ["OPEN"] * 4

    # The tables cannot be written: the job fails, and the mail says the dashboard is behind.
    class NoTables(FakeSpark):
        def createDataFrame(self, rows, schema):
            if "cluster_uri" in schema:
                raise RuntimeError("catalog is down")
            return super().createDataFrame(rows, schema)
    assert s.run(spark=NoTables()) == scan.EXIT_PROBLEMS
    assert "The result tables could not be written, so the dashboard does not show this run" in s.text()
    assert "catalog is down" in s.text()


def test_the_mail_integration_decides_whether_a_password_is_needed(monkeypatch):
    s = Scans(monkeypatch, "a2")
    seed(s.clusters["a2"])
    s.clusters["a2"].mail = {**INTEGRATION, "host": "smtp.example.com", "port": 465, "security": "SSL",
                             "authRequired": True, "username": "smtp-user", "password": "never-returned"}
    # IOMETE masks the password, so without the secret the report cannot be sent, and the job says why.
    assert s.run() == scan.EXIT_PROBLEMS and s.mails == []
    assert s.run(SCAN_SMTP_PASSWORD="from-the-secret") == scan.EXIT_OK
    server = s.servers[0]
    assert (server.host, server.port, server.security, server.user, server.password) == \
        ("smtp.example.com", 465, "SSL", "smtp-user", "from-the-secret")
    assert "from-the-secret" not in repr(server) and "never-returned" not in repr(server)

    # No integration in the cluster: nothing can be sent, and that fails the job after the tables are written.
    s.clusters["a2"].mail = None
    with pytest.raises(RuntimeError, match="a2 has no mail integration.*Email Config"):
        scan.mail_integration(scan.Settings(targets=[scan.Target("a2", "https://a2", "t")], scanner_cluster="a2"),
                              lambda t: FakeApi(t, s.clusters["a2"]))
    assert s.run() == scan.EXIT_PROBLEMS


def test_no_mail_without_recipients_and_settings_are_checked_before_the_scan():
    cluster = FakeCluster()
    seed(cluster)
    sent = []
    args = dict(spark_factory=FakeSpark, api_factory=lambda t: FakeApi(t, cluster),
                mailer=lambda server, message: sent.append(message))
    assert scan.main([], env=env_for("a2"), **args) == scan.EXIT_OK and sent == []
    assert not [c for c in cluster.calls if "integrations/email" in c]
    for env, problem in (({"SCAN_EMAIL_TO": "not-an-address", "SCAN_SOURCE_CLUSTER": "a2"}, "not an email address"),
                         ({"SCAN_EMAIL_TO": "a@b.c"}, "SCAN_SOURCE_CLUSTER"),
                         ({"SCAN_EMAIL_TO": "a@b.c", "SCAN_SOURCE_CLUSTER": "elsewhere"}, "one of the targets")):
        cluster.calls.clear()
        assert scan.main([], env=env_for("a2", **env), **args) == scan.EXIT_CONFIG_ERROR and not cluster.calls
        with pytest.raises(ValueError, match=problem):
            scan.Settings.from_env(env_for("a2", **env), scan.parse_args([]))
    settings = scan.email_settings({"SCAN_EMAIL_TO": "a@b.c;d@e.f", "SCAN_SMTP_PASSWORD": "pw"})
    assert settings["email_to"] == ["a@b.c", "d@e.f"]
    assert "pw" not in repr(scan.Settings(targets=[], **settings))


def test_long_lists_are_cut():
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    findings = [scan.Finding("a2", "https://a2", "d1", "Domain One", [], scan.SCOPE_COMPUTE, "spark.log.level", "DEBUG",
                             "sparkConf", compute_id=f"c{i:02d}", compute_name=f"c{i:02d}", compute_status="STOPPED")
                for i in range(30)]
    run.finish([scan.TargetResult("a2", "https://a2", findings=findings, computes_affected=30)])
    report = scan.email_report(run, scan.compare(run, []), [])
    text = scan.email_text(report)
    assert text.count("\nNEW ") == scan.EMAIL_LIST_LIMIT and "  and 5 more new, see the dashboard" in text
    assert report["tiles"][0] == (30, "New", "new")         # the number counts them all
    html = scan.email_html(report)
    assert html.count("<a href=") == scan.EMAIL_LIST_LIMIT and "and 5 more new, see the dashboard" in html


def test_the_html_part_escapes_what_it_shows_and_links_only_real_addresses():
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    finding = lambda cid, name, who: scan.Finding(
        "a2", "https://a2", "d1", "<Domain> & One", [], scan.SCOPE_COMPUTE, "spark.log.level", "DEBUG", "sparkConf",
        compute_id=cid, compute_name=name, compute_status="ACTIVE", updated_by=who)
    run.finish([scan.TargetResult("a2", "https://a2", computes_affected=3, findings=[
        finding("c1", "<script>alert(1)</script>", 'x"onmouseover="y@example.com'),
        finding("c2", "plain", "carol"), finding("c3", "nobody", None)])])
    html = scan.email_html(scan.email_report(run, scan.compare(run, []), ["tables <b>down</b>"]))
    assert "<script>" not in html and "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "&lt;Domain&gt; &amp; One" in html and "tables &lt;b&gt;down&lt;/b&gt;" in html
    assert html.count("mailto:") == 0 and "onmouseover=&quot;y@example.com" in html     # not an address: plain text
    assert ">carol<" in html and "(unknown)" in html


@pytest.fixture
def sink():
    server = Sink().start()
    yield server
    server.stop()


def server_for(sink, **changes) -> scan.MailServer:
    return scan.MailServer(**{**dict(host="127.0.0.1", port=sink.port, security="NONE",
                                     sender="Spark scan <scan@example.com>"), **changes})


def a_run() -> scan.Run:
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    run.finish([scan.TargetResult("a2", "https://a2", computes_affected=1, findings=[scan.Finding(
        "a2", "https://a2", "d1", "Domäne", [], scan.SCOPE_COMPUTE, "spark.log.level", "DEBUG", "sparkConf",
        compute_id="c1", compute_name="c-zürich", compute_status="STOPPED")])])
    return run


def test_send_email_hands_the_message_to_the_server(sink):
    settings = scan.Settings(targets=[], timeout=5)
    server = server_for(sink, user="scan-user", password="pw")
    to = ["team@example.com", "lead@example.com"]
    scan.send_email(settings, server, scan.build_email(to, server.sender, a_run(), None))
    got = sink.messages[0]
    assert got["from"] == "scan@example.com" and got["to"] == to and got["login"] == "scan-user"
    assert got["message"]["Subject"] == SUBJECT
    assert "c-zürich · Domäne" in got["message"].get_body(("plain",)).get_content()    # non-ASCII survives the trip
    assert got["message"].get_body(("html",)) is not None

    # A recipient the server refuses is an error, although the other one got the mail.
    with pytest.raises(RuntimeError, match="refused refused@example.com"):
        scan.send_email(settings, server_for(sink),
                        scan.build_email(["team@example.com", "refused@example.com"], server.sender, a_run(), None))


def test_send_email_gives_up_on_a_server_that_is_not_there(sink):
    server = server_for(sink)
    sink.stop()
    with pytest.raises(OSError):
        scan.send_email(scan.Settings(targets=[], timeout=5), server,
                        scan.build_email(["team@example.com"], server.sender, a_run(), None), retries=1, retry_delay=0)


def test_the_mail_shows_the_servers_message_without_its_json_wrapping_and_cuts_a_long_list():
    assert scan.error_text('d7 compute list: HTTP 403: {"errorMessage":"User does not have access to domain: d7",'
                           '"errorCode":"FORBIDDEN","status":403}') == \
        "d7 compute list: HTTP 403: User does not have access to domain: d7"
    assert scan.error_text('HTTP 500: {"message": "boom\\n  at line 3"}') == "HTTP 500: boom at line 3"
    assert scan.error_text('HTTP 502: {"errorMessage":"cut off in the mid') == 'HTTP 502: {"errorMessage":"cut off in the mid'
    assert scan.error_text("no response: connection refused") == "no response: connection refused"
    assert scan.error_text(None) == ""

    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    problems = [f'd{i} compute list: HTTP 403: {{"errorMessage":"no access to d{i}"}}' for i in range(30)]
    run.finish([scan.TargetResult("a2", "https://a2", status="FAILED", domains_scanned=2, computes_scanned=5,
                                  error="30 resource(s) not readable", problems=problems)])
    text = scan.email_text(scan.email_report(run, scan.compare(run, []), []))
    lines = box(text, "Scan incomplete · a2").split("\n")
    assert lines[1] == "  30 resources unreadable · 5 computes read in 2 domains"
    assert lines[2] == "  d0 compute list: HTTP 403: no access to d0" and len(lines) == 2 + scan.EMAIL_LIST_LIMIT + 1
    assert lines[-1] == "  and 5 more, see targets[].error in the runs table"
    # A scan that stopped says why, in the exception's own words.
    run.finish([], error="RuntimeError: the thread pool is gone")
    assert "! The scan stopped: RuntimeError: the thread pool is gone" in \
        scan.email_text(scan.email_report(run, None, []))


def test_a_run_that_leaves_nothing_open_sends_no_mail(monkeypatch):
    s = Scans(monkeypatch, "a2")
    a2 = s.clusters["a2"]
    a2.add_domain("d1", "Domain One", owners=["owner1"])
    a2.add_compute("d1", "c-debug", {"spark.log.level": "DEBUG"})
    a2.add_compute("d1", "c-fine", {})
    assert s.run() == scan.EXIT_OK and len(s.mails) == 1         # a compute to fix: mailed

    # The compute is fixed and the cluster was scanned completely: nothing is open, so nobody is mailed, the
    # mail integration is not even asked, and the job is fine. The fix is in the changes table.
    next(c for c in a2.computes["d1"] if c["id"] == "c-debug")["sparkConfig"] = {}
    a2.calls.clear()
    assert s.run() == scan.EXIT_OK and len(s.mails) == 1
    assert not [c for c in a2.calls if "integrations/email" in c]
    assert recorded(s) == {"c-debug": ("BETTER", False, "the setting is gone or the compute was deleted")}
    assert s.run() == scan.EXIT_OK and len(s.mails) == 1         # still clean, still silent
    # A mail server that is down cannot fail a run that has nothing to say.
    s.clusters["a2"].mail = None
    assert s.run() == scan.EXIT_OK

    # A cluster that is not scanned completely is open too, with no compute to fix at all.
    s.clusters["a2"].mail = dict(INTEGRATION)
    a2.add_domain("d2", "Domain Two", owners=["owner2"])
    a2.forbidden = {"d2"}
    assert s.run() == scan.EXIT_OK and len(s.mails) == 2
    assert numbers(s.text()) == "1 new · 0 fixed · 0 still open · 0 running" and rows(s.text()) == {}
    a2.forbidden = set()
    assert s.run() == scan.EXIT_OK and len(s.mails) == 2         # complete again: fixed, and silent

    # A compute that turns up is mailed in the run that finds it.
    a2.add_compute("d2", "c-late", {"spark.log.level": "DEBUG"}, status="ACTIVE")
    assert s.run() == scan.EXIT_OK and len(s.mails) == 3
    assert rows(s.text()) == {("c-late", "a2"): ("NEW", "Running")}
    assert scan.open_count(scan.Run("r", s.day, "a2", "k", "v"), None) == 0
