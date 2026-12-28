"""The report in Teams: the same content as the mail, as a card, under the same rule, through a webhook."""

import json
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import spark_config_scan as scan
from test_report_mail import Scans, numbers, rows
from test_spark_config_scan import FakeApi, FakeCluster, FakeSpark, env_for, seed

HOOK = {"SCAN_TEAMS_WEBHOOK": "https://prod-1.westeurope.logic.azure.com/workflows/abc/triggers/manual/paths/invoke?sig=s3cr3t-sig"}


def card_of(message: dict) -> dict:
    assert message["type"] == "message" and len(message["attachments"]) == 1
    attachment = message["attachments"][0]
    assert attachment["contentType"] == "application/vnd.microsoft.card.adaptive" and attachment["contentUrl"] is None
    return attachment["content"]


def texts(node) -> list[str]:
    """Every text of a card, in reading order."""
    if isinstance(node, dict):
        return ([node["text"]] if node.get("type") == "TextBlock" else []) + [x for v in node.values() for x in texts(v)]
    return [x for v in node for x in texts(v)] if isinstance(node, list) else []


def table_of(card: dict) -> list[list[list[str]]]:
    """The compute table of a card: per row, per cell, its texts. Without the header row."""
    table = next(b for b in card["body"] if b["type"] == "Table")
    return [[texts(c) for c in r["cells"]] for r in table["rows"][1:]]


def test_the_card_says_what_the_mail_says_and_goes_out_with_it(monkeypatch):
    s = Scans(monkeypatch, "a2")
    a2 = s.clusters["a2"]
    seed(a2)
    assert s.run(**HOOK) == scan.EXIT_OK
    assert len(s.mails) == 1 and len(s.posts) == 1          # one run, both channels
    card = card_of(s.posts[0])
    assert (card["type"], card["version"], card["msteams"]) == ("AdaptiveCard", "1.5", {"width": "Full"})
    said = texts(card)
    # Title and status, what and when, the totals: the lines of the mail.
    mail = s.text().split("\n")
    assert said[:3] == [scan.DEFAULT_TITLE, "SUCCEEDED", "**spark.log.level=DEBUG** · Dec 15, 06:00 UTC · first run"]
    assert mail[0] == f"{scan.DEFAULT_TITLE} · SUCCEEDED"
    assert said[-1] == mail[-2] == "1 cluster · 6 computes · 2 domains scanned"
    # The four numbers of the mail, as tiles.
    tiles = card["body"][2]["columns"]
    assert " · ".join(f"{texts(c)[0]} {texts(c)[1].split(' ', 1)[1].lower()}" for c in tiles) == numbers(s.text())
    assert [c["style"] for c in tiles] == ["attention", "emphasis", "emphasis", "attention"]     # a zero is grey
    assert s.posts[0]["summary"] == f"{scan.DEFAULT_TITLE} · SUCCEEDED · " + numbers(s.text())
    # One row per compute with the status, the link, the state, domain and cluster, and the owner: as mailed.
    table = table_of(card)
    assert len(table) == len(rows(s.text())) == 4
    assert table[0] == [["\U0001f53a New"],
                        ["[c-inherits](https://a2.example.com/domains/d1/computes/c-inherits)", "\u25b6\ufe0f Running"],
                        ["Domain One", "a2"], ["[bob](mailto:bob@example.com)"]]
    assert [(r[0][0].split()[-1].upper(), r[1][1].split()[-1]) for r in table] == \
        [(status, state) for status, state in rows(s.text()).values()]
    # Like the mail: names and links, never a config value, a secret, a token or the webhook itself.
    whole = json.dumps(s.posts[0])
    assert "s3cret" not in whole and "AKIA" not in whole and "token-a2" not in whole and "s3cr3t-sig" not in whole

    # The next run: fixed, started and still open, and a cluster that is not covered, with its error text.
    a2.computes["d2"] = [c for c in a2.computes["d2"] if c["id"] != "c-envvar"]
    next(c for c in a2.computes["d1"] if c["id"] == "c-own-debug")["driverStatus"] = "ACTIVE"
    a2.add_domain("d3", "Domain Three", owners=["o"])
    a2.forbidden = {"d3"}
    assert s.run(**HOOK) == scan.EXIT_OK
    card = card_of(s.posts[1])
    said = texts(card)
    assert said[1] == "PARTIAL" and said[2].endswith("· vs Dec 15, 06:00")
    assert [r[0][0] for r in table_of(card)] == ["\U0001f53a Started", "\u2705 Fixed", "\u23f3 Open", "\u23f3 Open"]
    assert table_of(card)[0][1][1] == "\u25b6\ufe0f Running · open since Dec 15"
    box = next(b for b in card["body"] if b["type"] == "Container" and "Scan incomplete" in texts(b)[0])
    assert box["style"] == "attention"          # it was scanned completely in the last run
    assert texts(box) == ["\U0001f53a **Scan incomplete · a2** (it was scanned completely in the last run)",
                          "2 resources unreadable · 5 computes read in 2 domains",
                          "d3 Global Spark Settings: HTTP 403: Authorization failed",
                          "d3 compute list: HTTP 403: Authorization failed"]
    assert numbers(s.text()) in s.posts[1]["summary"]


def test_teams_follows_the_rule_of_the_mail_and_does_not_need_the_mail(monkeypatch):
    cluster = FakeCluster()
    cluster.add_domain("d1", "Domain One", owners=["o"])
    cluster.add_compute("d1", "c-debug", {"spark.log.level": "DEBUG"})
    spark, posts = FakeSpark(), []

    def run(poster=None, **env):
        return scan.main([], env=env_for("a2", **HOOK, **env), spark_factory=lambda: spark,
                         api_factory=lambda t: FakeApi(t, cluster),
                         poster=poster or (lambda message: posts.append(message) or "teams.example"))
    # No SCAN_EMAIL_TO and no SCAN_SOURCE_CLUSTER: the mail integration is never asked, the card still goes out.
    assert run() == scan.EXIT_OK and len(posts) == 1
    assert not [c for c in cluster.calls if "integrations/email" in c]
    # Nothing is open after this run: no post, like no mail, and the job is fine.
    next(c for c in cluster.computes["d1"] if c["id"] == "c-debug")["sparkConfig"] = {}
    assert run() == scan.EXIT_OK and len(posts) == 1
    # A cluster that is not scanned completely is open: posted.
    cluster.forbidden = {"d1"}
    assert run() == scan.EXIT_PROBLEMS and len(posts) == 2      # nothing could be read: the run itself failed
    assert texts(card_of(posts[1]))[1] == "FAILED" and "\u26a0\ufe0f No cluster could be read." in texts(card_of(posts[1]))

    # A post that is due and cannot be made fails the job, after the tables are written.
    cluster.forbidden = set()
    cluster.add_compute("d1", "c-new", {"spark.log.level": "DEBUG"})

    def refuse(message):
        raise RuntimeError("the Teams webhook at teams.example answered HTTP 400")
    before = len(spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"])
    assert run(poster=refuse) == scan.EXIT_PROBLEMS
    assert len(spark.tables["spark_catalog.iomete_system_db.spark_config_scan_runs"]) == before + 1


def test_a_failed_post_does_not_stop_the_mail_and_a_failed_mail_does_not_stop_the_post(monkeypatch):
    s = Scans(monkeypatch, "a2")
    seed(s.clusters["a2"])

    def refuse(message):
        raise RuntimeError("no")
    assert s.run(poster=refuse, **HOOK) == scan.EXIT_PROBLEMS and len(s.mails) == 1

    def broken(server, message):
        raise OSError("connection refused")
    assert s.run(mailer=broken, **HOOK) == scan.EXIT_PROBLEMS and len(s.posts) == 1


def test_the_webhook_is_checked_before_the_scan_and_never_shown():
    cluster = FakeCluster()
    seed(cluster)
    args = dict(spark_factory=FakeSpark, api_factory=lambda t: FakeApi(t, cluster))
    for bad in ("http://example.com/hook", "example.com/hook", "https://"):
        assert scan.main([], env=env_for("a2", SCAN_TEAMS_WEBHOOK=bad), **args) == scan.EXIT_CONFIG_ERROR
        assert not cluster.calls
        with pytest.raises(ValueError, match="SCAN_TEAMS_WEBHOOK: not an https URL") as caught:
            scan.Settings.from_env(env_for("a2", SCAN_TEAMS_WEBHOOK=bad), scan.parse_args([]))
        assert bad not in str(caught.value)
    settings = scan.Settings.from_env(env_for("a2", **HOOK), scan.parse_args([]))
    assert settings.teams_webhook == HOOK["SCAN_TEAMS_WEBHOOK"] and "s3cr3t-sig" not in repr(settings)
    assert scan.teams_settings({}) == {}


def a_run(computes: int, problems: int = 0, name=lambda i: f"c{i:03d}") -> scan.Run:
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    findings = [scan.Finding("a2", "https://a2", "d1", "Domain One", [], scan.SCOPE_COMPUTE, "spark.log.level", "DEBUG",
                             "sparkConf", compute_id=f"c{i}", compute_name=name(i), compute_status="STOPPED",
                             updated_by_email="someone.with.a.long.name@example.com") for i in range(computes)]
    errors = [f'd{i} compute list: HTTP 403: {{"errorMessage":"User does not have access to domain: d{i}"}}'
              for i in range(problems)]
    run.finish([scan.TargetResult("a2", "https://a2", findings=findings, computes_affected=computes, problems=errors,
                                  status="FAILED" if problems else "OK", domains_scanned=1, computes_scanned=computes,
                                  error="x" if problems else None)])
    return run


def test_a_long_report_is_cut_until_teams_takes_it():
    """Teams refuses a message over 28 KB, and one row of the table is most of a kilobyte."""
    run = a_run(200, problems=60)
    message = scan.teams_message(run, scan.compare(run, []))
    assert len(json.dumps(message).encode()) <= scan.TEAMS_MAX_BYTES < 28_000
    card = card_of(message)
    shown = len(table_of(card))
    assert 0 < shown < scan.EMAIL_LIST_LIMIT and f"and {200 - shown} more new, see the dashboard" in texts(card)
    # Markdown is escaped in every text, so that "targets[].error" is not read as the start of a link.
    assert f"and {60 - shown} more, see targets\\[\\].error in the runs table" in texts(card)
    assert texts(card["body"][2]["columns"][0])[0] == "201"       # the number still counts them all, and the cluster
    # A short report is not cut at all.
    small = card_of(scan.teams_message(a_run(3), scan.compare(a_run(3), [])))
    assert len(table_of(small)) == 3 and not [x for x in texts(small) if " more " in x]


def test_names_cannot_turn_into_formatting_or_links():
    run = a_run(1, name=lambda i: "etl_*prod*_[x](https://evil.example)`code`")
    card = card_of(scan.teams_message(run, scan.compare(run, [])))
    name = table_of(card)[0][1][0]
    assert name == "[etl\\_\\*prod\\*\\_\\[x\\](https://evil.example)\\`code\\`](https://a2/domains/d1/computes/c0)"
    assert scan.teams_md("a\nb  c") == "a b c" and scan.teams_md(None) == ""


class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.received.append((self.path, self.headers["Content-Type"], json.loads(body)))
        self.send_response(self.server.answer)
        self.end_headers()
        if self.server.answer >= 400:
            self.wfile.write(b'{"error":{"code":"InvalidRequestContent","message":"bad card"}}')

    def log_message(self, *args):
        pass


@pytest.fixture
def hook():
    server = HTTPServer(("127.0.0.1", 0), Hook)
    server.received, server.answer = [], 202
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def test_send_teams_posts_the_card_and_says_what_went_wrong_without_the_url(hook):
    url = f"http://127.0.0.1:{hook.server_port}/workflows/abc?sig=s3cr3t-sig"
    settings = scan.Settings(targets=[], timeout=5, teams_webhook=url)
    run = a_run(2)
    message = scan.teams_message(run, scan.compare(run, []))
    assert scan.send_teams(settings, message) == "127.0.0.1"
    path, content_type, got = hook.received[0]
    assert path == "/workflows/abc?sig=s3cr3t-sig" and content_type == "application/json" and got == message
    assert "·" in json.dumps(got, ensure_ascii=False)       # non-ASCII text survives the trip

    # The webhook refuses the card: an error with the host and the answer, once, and without the secret URL.
    hook.answer = 400
    with pytest.raises(RuntimeError) as caught:
        scan.send_teams(settings, message, retry_delay=0)
    assert str(caught.value).startswith("the Teams webhook at 127.0.0.1 answered HTTP 400: ")
    assert "bad card" in str(caught.value) and "sig" not in str(caught.value) and len(hook.received) == 2
    # Nobody there: retried, then an error, again without the URL.
    hook.shutdown()
    hook.server_close()
    with pytest.raises(RuntimeError, match="the Teams webhook at 127.0.0.1 did not answer") as caught:
        scan.send_teams(settings, message, retries=1, retry_delay=0)
    assert "sig" not in str(caught.value)


def test_a_report_that_is_too_long_even_with_empty_lists_is_shortened_and_says_so():
    """Very many clusters that are not covered, or a very long error: Teams would refuse the post, and the
    channel would hear nothing on the day it matters most."""
    run = scan.Run("r1", datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc), "a2", "spark.log.level", "DEBUG")
    run.finish([scan.TargetResult(f"cluster-{i:03d}", f"https://c{i}", status="FAILED", unread=None,
                                  error="no response: " + "connection refused " * 20) for i in range(300)],
               error="Boom: " + "x" * 100_000)
    message = scan.teams_message(run, scan.compare(run, []), ["a note " * 2000])
    assert len(json.dumps(message).encode()) <= scan.TEAMS_MAX_BYTES
    said = texts(card_of(message))
    assert "This report was too long for Teams and is shortened; the dashboard and the runs table have all of it." in said
    assert "and 290 more clusters, see the runs table" in said
    assert len([x for x in said if "Unreachable" in x]) == scan.TEAMS_SHORT_BOXES
    assert said[5] == "300" and any(x.startswith("\u26a0\ufe0f The scan stopped: Boom: xxx") for x in said)  # the numbers stay
    # The mail has no such limit and keeps all of it.
    assert scan.email_text(scan.email_report(run, scan.compare(run, []), [])).count("Unreachable") == 300
