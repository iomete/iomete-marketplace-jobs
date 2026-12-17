"""Stats go to the event stream's /compute/ingest, and to Spark SQL only where the platform cannot take them."""

import json
import logging
import socket
import struct
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock

import pytest
import requests

from config import TableMetadata
from data_compaction_job import stats_emitter
from data_compaction_job.stats_emitter import (
    ERRORS_SCHEMA, ERRORS_TABLE, INGEST_URL_CONF, METRICS_SCHEMA, METRICS_TABLE,
    EventStreamWriter, SparkSqlWriter, StatsBatcher, StatsWriter, compute_ingest_url, init_emitter, close_emitter,
)

START = datetime(2026, 12, 16, 10, 0, 0, 123000, tzinfo=timezone.utc)
END = datetime(2026, 12, 16, 10, 0, 5, 456000, tzinfo=timezone.utc)
START_MILLIS = 1797415200123
END_MILLIS = 1797415205456
TABLE = TableMetadata(catalog="spark_catalog", database="sales", table="orders")


class EventStream:
    """A local stand-in for the event stream that records what it is sent."""

    def __init__(self, status=200):
        self.status = status
        # Answers for single tables, over `status`.
        self.statuses = {}
        # "close" or "reset": read the request, then drop the connection without answering.
        self.drop = None
        self.requests = []
        stream = self

        class Handler(BaseHTTPRequestHandler):
            reset = False

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                stream.requests.append({
                    "path": self.path,
                    "table": self.headers["table"],
                    "content_type": self.headers["Content-Type"],
                    "body": json.loads(body),
                })
                if stream.drop:
                    self.reset = stream.drop == "reset"
                    self.close_connection = True
                    return
                self.send_response(stream.statuses.get(self.headers["table"], stream.status))
                self.send_header("Content-Length", "0")
                self.end_headers()

            def finish(self):
                super().finish()
                if self.reset:
                    # Closed with no linger time before the server shuts it down, so the client gets a reset.
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    self.connection.close()

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def internal_url(self):
        return f"http://127.0.0.1:{self.server.server_port}/internal/ingest"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture(autouse=True)
def restore_global_batcher():
    saved = stats_emitter._stats_batcher
    yield
    stats_emitter._stats_batcher = saved


def spark_with(url=None):
    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, default=None: url if key == INGEST_URL_CONF else default
    spark.sparkContext.applicationId = "spark-app-1"
    return spark


def add_metric(batcher, query="CALL rewrite_data_files"):
    batcher.add_metric("spark-app-1", TABLE, "REWRITE_DATA_FILES", query, {"rewritten files": "3"}, START, END)


def add_error(batcher):
    batcher.add_error("spark-app-1", TABLE, "EXPIRE_SNAPSHOTS", "boom", START, END)


def sql_statements(spark):
    return [c.args[0] for c in spark.sql.call_args_list]


class TestIngestUrl:

    def test_the_internal_ingest_url_is_turned_into_compute_ingest(self):
        assert compute_ingest_url("https://cp.example.com/internal/ingest") == "https://cp.example.com/compute/ingest"
        assert compute_ingest_url(
            "http://iom-event-stream.iomete-system.svc.cluster.local:4444/internal/ingest/"
        ) == "http://iom-event-stream.iomete-system.svc.cluster.local:4444/compute/ingest"

    def test_a_compute_ingest_url_is_kept(self):
        assert compute_ingest_url("https://cp.example.com/compute/ingest") == "https://cp.example.com/compute/ingest"

    @pytest.mark.parametrize("url", [None, "", "   "])
    def test_no_url_means_no_event_stream(self, url):
        assert compute_ingest_url(url) is None


class TestHappyPath:

    def test_metrics_are_posted_as_a_json_array_with_the_table_header(self):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=100)
            batcher = stats_emitter._stats_batcher
            add_metric(batcher)
            close_emitter(spark)

        assert len(stream.requests) == 1
        request = stream.requests[0]
        assert request["path"] == "/compute/ingest"
        assert request["table"] == "spark_catalog.iomete_system_db.table_optimisation_run_metrics"
        assert request["content_type"] == "application/json"
        assert request["body"] == [{
            "spark_app_id": "spark-app-1",
            "catalog_name": "spark_catalog",
            "database_name": "sales",
            "table_name": "orders",
            "operation": "REWRITE_DATA_FILES",
            "query": "CALL rewrite_data_files",
            "metrics": {"rewritten files": "3"},
            "start_time": START_MILLIS,
            "end_time": END_MILLIS,
        }]

    def test_errors_are_posted_to_the_errors_table(self):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark)
            add_error(stats_emitter._stats_batcher)
            close_emitter(spark)

        request = stream.requests[0]
        assert request["table"] == "spark_catalog.iomete_system_db.table_optimisation_run_errors"
        assert request["body"] == [{
            "spark_app_id": "spark-app-1",
            "catalog_name": "spark_catalog",
            "database_name": "sales",
            "table_name": "orders",
            "operation": "EXPIRE_SNAPSHOTS",
            "error": "boom",
            "start_time": START_MILLIS,
            "end_time": END_MILLIS,
        }]

    def test_the_keys_are_the_tables_column_names(self):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark)
            add_metric(stats_emitter._stats_batcher)
            add_error(stats_emitter._stats_batcher)
            close_emitter(spark)

        bodies = {r["table"]: r["body"][0] for r in stream.requests}
        assert list(bodies[METRICS_TABLE]) == METRICS_SCHEMA.fieldNames()
        assert list(bodies[ERRORS_TABLE]) == ERRORS_SCHEMA.fieldNames()

    def test_rows_are_sent_a_batch_at_a_time(self):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=2)
            batcher = stats_emitter._stats_batcher
            for i in range(3):
                add_metric(batcher, query=f"q{i}")
            assert [len(r["body"]) for r in stream.requests] == [2]
            close_emitter(spark)

        assert [[row["query"] for row in r["body"]] for r in stream.requests] == [["q0", "q1"], ["q2"]]
        assert batcher.metrics_batch == []

    def test_nothing_is_created_or_altered_through_spark(self):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            add_metric(stats_emitter._stats_batcher)
            add_error(stats_emitter._stats_batcher)
            close_emitter(spark)

        assert len(stream.requests) == 2
        spark.sql.assert_not_called()
        spark.createDataFrame.assert_not_called()


class TestFallback:

    @pytest.mark.parametrize("status", [404, 403])
    def test_a_platform_without_compute_ingest_writes_through_spark_sql(self, status, caplog):
        with EventStream(status=status) as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            with caplog.at_level(logging.WARNING):
                add_metric(stats_emitter._stats_batcher)
                add_error(stats_emitter._stats_batcher)
                add_metric(stats_emitter._stats_batcher)
            close_emitter(spark)

        # Asked once per table; the table's next batch goes straight to Spark SQL.
        assert [r["table"] for r in stream.requests] == [METRICS_TABLE, ERRORS_TABLE]
        insert = spark.createDataFrame.return_value.write.mode.return_value.insertInto
        assert [c.args[0] for c in insert.call_args_list] == [METRICS_TABLE, ERRORS_TABLE, METRICS_TABLE]
        assert len(lasting_fallback_warnings(caplog)) == 2

    def test_a_missing_table_does_not_move_the_other_table_to_spark_sql(self):
        with EventStream() as stream:
            stream.statuses[ERRORS_TABLE] = 404
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            writer = stats_emitter._stats_batcher.writer
            for _ in range(2):
                add_error(stats_emitter._stats_batcher)
                add_metric(stats_emitter._stats_batcher)
            close_emitter(spark)

        assert [r["table"] for r in stream.requests] == [ERRORS_TABLE, METRICS_TABLE, METRICS_TABLE]
        assert writer.spark_sql_tables == {ERRORS_TABLE}
        insert = spark.createDataFrame.return_value.write.mode.return_value.insertInto
        assert [c.args[0] for c in insert.call_args_list] == [ERRORS_TABLE, ERRORS_TABLE]

    def test_an_unreachable_event_stream_writes_through_spark_sql_and_is_asked_again(self, caplog, monkeypatch):
        # A bound port nobody listens on: refused (on macOS, a connect timeout), and no other process can take it.
        monkeypatch.setattr(stats_emitter, "INGEST_TIMEOUT_SECONDS", (0.5, 5))
        with socket.socket() as closed_port:
            closed_port.bind(("127.0.0.1", 0))
            spark = spark_with(f"http://127.0.0.1:{closed_port.getsockname()[1]}/internal/ingest")
            init_emitter(spark, batch_size=1)
            writer = stats_emitter._stats_batcher.writer
            with caplog.at_level(logging.WARNING):
                add_metric(stats_emitter._stats_batcher)
                add_error(stats_emitter._stats_batcher)
            close_emitter(spark)

        # An event stream pod that is restarting refuses connections for a moment: only three in a row stop it.
        self.assert_written_through_spark_sql(spark)
        assert writer.event_stream is not None
        assert len(fallback_warnings(caplog)) == 1
        assert lasting_fallback_warnings(caplog) == []

    @pytest.mark.parametrize("drop", ["close", "reset"])
    def test_a_connection_dropped_after_the_request_is_a_passing_failure(self, drop):
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            writer = stats_emitter._stats_batcher.writer
            stream.drop = drop
            add_metric(stats_emitter._stats_batcher, query="dropped")
            stream.drop = None
            add_metric(stats_emitter._stats_batcher, query="answered")
            close_emitter(spark)

        # The dropped batch went through Spark SQL; the next one still went to the event stream.
        assert [r["body"][0]["query"] for r in stream.requests] == ["dropped", "answered"]
        assert writer.event_stream is not None
        assert [c.args[0][0]["query"] for c in spark.createDataFrame.call_args_list] == ["dropped"]

    def test_no_configured_url_writes_through_spark_sql(self, caplog):
        spark = spark_with(None)
        with caplog.at_level(logging.WARNING):
            init_emitter(spark, batch_size=1)
            add_metric(stats_emitter._stats_batcher)
            add_error(stats_emitter._stats_batcher)
        close_emitter(spark)

        self.assert_written_through_spark_sql(spark)
        assert len(fallback_warnings(caplog)) == 1

    def test_a_passing_failure_falls_back_for_that_batch_only(self):
        with EventStream(status=500) as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            add_metric(stats_emitter._stats_batcher)
            stream.status = 200
            add_metric(stats_emitter._stats_batcher)
            close_emitter(spark)

        assert len(stream.requests) == 2
        assert spark.createDataFrame.call_count == 1

    def test_the_fallback_creates_the_tables_once(self):
        spark = spark_with(None)
        init_emitter(spark, batch_size=1)
        for _ in range(3):
            add_metric(stats_emitter._stats_batcher)
        close_emitter(spark)

        assert len(sql_statements(spark)) == 5

    def test_a_failing_prepare_statement_does_not_stop_the_insert(self):
        spark = spark_with(None)
        spark.sql.side_effect = Exception("permission denied")
        init_emitter(spark, batch_size=1)
        add_metric(stats_emitter._stats_batcher)

        spark.createDataFrame.return_value.write.mode.return_value.insertInto.assert_called_once_with(METRICS_TABLE)

    def test_repeated_passing_failures_pause_the_event_stream(self, caplog):
        with EventStream(status=500) as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            with caplog.at_level(logging.WARNING):
                for _ in range(5):
                    add_metric(stats_emitter._stats_batcher)
            close_emitter(spark)

        assert len(stream.requests) == stats_emitter.MAX_CONSECUTIVE_FAILURES
        assert spark.createDataFrame.call_count == 5
        assert len(pause_warnings(caplog)) == 1
        assert lasting_fallback_warnings(caplog) == []

    def test_a_lasting_failure_after_a_passing_one_is_still_a_warning(self, caplog):
        with EventStream(status=500) as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=1)
            with caplog.at_level(logging.WARNING):
                add_metric(stats_emitter._stats_batcher)
                stream.status = 404
                add_metric(stats_emitter._stats_batcher)
            close_emitter(spark)

        assert len(fallback_warnings(caplog)) == 2
        assert len(lasting_fallback_warnings(caplog)) == 1

    def test_a_url_without_a_scheme_stops_using_the_event_stream(self):
        spark = spark_with("iom-event-stream:4444/internal/ingest")
        init_emitter(spark, batch_size=1)
        add_metric(stats_emitter._stats_batcher)

        assert stats_emitter._stats_batcher.writer.event_stream is None
        assert spark.createDataFrame.call_count == 1

    def test_the_fallback_prepares_the_tables_again_after_a_failed_insert(self):
        spark = spark_with(None)
        spark.createDataFrame.side_effect = [Exception("table not found"), MagicMock()]
        init_emitter(spark, batch_size=1)
        batcher = stats_emitter._stats_batcher

        add_metric(batcher)
        close_emitter(spark)

        statements = sql_statements(spark)
        assert len(statements) == 8
        # Only the creates run again: each ALTER that works is a commit on the table.
        assert [i for i, s in enumerate(statements) if s.startswith("ALTER")] == [3, 4]
        assert batcher.metrics_batch == []

    def test_when_both_paths_fail_nothing_is_raised_and_the_rows_are_kept(self):
        spark = spark_with(None)
        spark.createDataFrame.side_effect = Exception("access denied")
        init_emitter(spark, batch_size=1)
        batcher = stats_emitter._stats_batcher

        add_metric(batcher)
        close_emitter(spark)

        assert len(batcher.metrics_batch) == 1

    @staticmethod
    def assert_written_through_spark_sql(spark):
        statements = sql_statements(spark)
        assert statements[0] == "create DATABASE IF NOT EXISTS spark_catalog.iomete_system_db"
        assert any(s.startswith(f"create TABLE IF NOT EXISTS {METRICS_TABLE}") for s in statements)
        assert any(s.startswith(f"create TABLE IF NOT EXISTS {ERRORS_TABLE}") for s in statements)
        insert = spark.createDataFrame.return_value.write.mode.return_value.insertInto
        assert [c.args[0] for c in insert.call_args_list] == [METRICS_TABLE, ERRORS_TABLE]
        schemas = [c.kwargs["schema"] for c in spark.createDataFrame.call_args_list]
        assert schemas == [METRICS_SCHEMA, ERRORS_SCHEMA]


def fallback_warnings(caplog):
    return [r for r in caplog.records
            if r.levelno == logging.WARNING and "instead of the event stream" in r.getMessage()]


def lasting_fallback_warnings(caplog):
    return [r for r in fallback_warnings(caplog) if "for the rest of the run" in r.getMessage()]


def pause_warnings(caplog):
    return [r for r in fallback_warnings(caplog) if "failures in a row" in r.getMessage()]


class TestEventStreamWriter:

    def test_a_timeout_is_a_passing_failure(self):
        session = MagicMock()
        session.post.side_effect = requests.Timeout("slow")
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session),
                             fallback=MagicMock(spec=SparkSqlWriter))

        assert writer.write(METRICS_TABLE, [{"start_time": START}]) == 1
        assert writer.event_stream is not None
        writer.fallback.write.assert_called_once()

    @pytest.mark.parametrize("error", [
        requests.exceptions.ConnectTimeout("no connection"),
        requests.exceptions.ConnectionError("Connection refused"),
    ], ids=["connect timeout", "refused"])
    def test_a_connection_that_never_opened_is_a_passing_failure(self, error, caplog):
        session = MagicMock()
        session.post.side_effect = error
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session),
                             fallback=MagicMock(spec=SparkSqlWriter))

        with caplog.at_level(logging.WARNING):
            assert writer.write(METRICS_TABLE, [{"start_time": START}]) == 1
        assert writer.event_stream is not None
        writer.fallback.write.assert_called_once()
        assert "request to http://x/compute/ingest failed" in fallback_warnings(caplog)[0].getMessage()

    def test_an_overloaded_event_stream_is_asked_again_after_a_short_wait(self):
        session = MagicMock()
        session.post.side_effect = [MagicMock(status_code=503, text="Server overloaded"),
                                    MagicMock(status_code=503, text="Server overloaded"),
                                    MagicMock(status_code=200)]
        sleeps = []
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session, sleep=sleeps.append),
                             fallback=MagicMock(spec=SparkSqlWriter))

        assert writer.write(METRICS_TABLE, [{"start_time": START}]) == 1
        assert sleeps == [2, 4]
        writer.fallback.write.assert_not_called()

    def test_an_event_stream_that_stays_overloaded_falls_back_for_that_batch(self):
        session = MagicMock()
        session.post.return_value = MagicMock(status_code=503, text="Server overloaded")
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session, sleep=lambda _: None),
                             fallback=MagicMock(spec=SparkSqlWriter))

        assert writer.write(METRICS_TABLE, [{"start_time": START}]) == 1
        assert session.post.call_count == stats_emitter.MAX_ATTEMPTS
        writer.fallback.write.assert_called_once()
        assert writer.event_stream is not None

    def test_the_event_stream_is_asked_again_after_the_pause(self):
        session = MagicMock()
        session.post.side_effect = requests.Timeout("slow")
        now = [0.0]
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session),
                             fallback=MagicMock(spec=SparkSqlWriter), clock=lambda: now[0])
        failures = stats_emitter.MAX_CONSECUTIVE_FAILURES
        for _ in range(failures + 1):
            assert writer.write(METRICS_TABLE, [{"start_time": START}]) == 1
        assert session.post.call_count == failures

        # One more failure after the pause starts the next pause.
        now[0] += stats_emitter.EVENT_STREAM_PAUSE_SECONDS
        writer.write(METRICS_TABLE, [{"start_time": START}])
        writer.write(METRICS_TABLE, [{"start_time": START}])
        assert session.post.call_count == failures + 1

        # A success ends them.
        now[0] += stats_emitter.EVENT_STREAM_PAUSE_SECONDS
        session.post.side_effect = None
        session.post.return_value = MagicMock(status_code=200)
        writer.write(METRICS_TABLE, [{"start_time": START}])
        writer.write(METRICS_TABLE, [{"start_time": START}])
        assert session.post.call_count == failures + 3
        assert writer.fallback.write.call_count == failures + 3

    def test_a_401_stops_using_the_event_stream(self):
        session = MagicMock()
        session.post.return_value = MagicMock(status_code=401, text="no")
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session),
                             fallback=MagicMock(spec=SparkSqlWriter))

        writer.write(METRICS_TABLE, [{"start_time": START}])
        assert writer.event_stream is None

    def test_a_naive_timestamp_is_read_as_utc(self):
        session = MagicMock()
        session.post.return_value = MagicMock(status_code=200)
        EventStreamWriter("http://x/compute/ingest", session).write(
            METRICS_TABLE, [{"start_time": START.replace(tzinfo=None)}])

        assert json.loads(session.post.call_args.kwargs["data"]) == [{"start_time": START_MILLIS}]

    def test_a_batcher_without_a_writer_keeps_its_rows(self):
        batcher = StatsBatcher(batch_size=1)
        add_metric(batcher)
        assert len(batcher.metrics_batch) == 1


class TestKeptRows:

    def test_rows_no_path_took_wait_for_another_batch_before_the_next_try(self):
        batcher = StatsBatcher(batch_size=2)
        batcher.writer = MagicMock(spec=StatsWriter)
        batcher.writer.write.side_effect = [0, 4, 2]
        for _ in range(6):
            add_metric(batcher)

        # Tried at 2 rows, not again until 4; once written, every 2 rows again.
        assert [len(c.args[1]) for c in batcher.writer.write.call_args_list] == [2, 4, 2]
        assert batcher.metrics_batch == []

    def test_only_the_newest_batches_are_kept(self, monkeypatch, caplog):
        monkeypatch.setattr(stats_emitter, "MAX_KEPT_BATCHES", 2)
        batcher = StatsBatcher(batch_size=2)
        batcher.writer = MagicMock(spec=StatsWriter)
        batcher.writer.write.return_value = 0
        with caplog.at_level(logging.ERROR):
            for i in range(7):
                add_metric(batcher, query=f"q{i}")

        assert [row["query"] for row in batcher.metrics_batch] == ["q2", "q3", "q4", "q5", "q6"]
        assert "Dropped the 2 oldest metric records" in caplog.text


class TestRequestSize:

    def test_a_batch_over_the_size_limit_is_split_into_requests(self, monkeypatch):
        monkeypatch.setattr(stats_emitter, "MAX_REQUEST_BYTES", 1000)
        with EventStream() as stream:
            spark = spark_with(stream.internal_url)
            init_emitter(spark, batch_size=10)
            batcher = stats_emitter._stats_batcher
            for i in range(10):
                add_metric(batcher, query=f"q{i}-" + "x" * 300)
            close_emitter(spark)

        assert len(stream.requests) > 1
        assert all(len(json.dumps(r["body"], separators=(",", ":"))) <= 1000 for r in stream.requests)
        sent = [row["query"][:3].rstrip("-") for r in stream.requests for row in r["body"]]
        assert sent == [f"q{i}" for i in range(10)]
        assert batcher.metrics_batch == []
        spark.createDataFrame.assert_not_called()

    def test_only_the_rows_not_sent_go_through_spark_sql(self, monkeypatch):
        monkeypatch.setattr(stats_emitter, "MAX_REQUEST_BYTES", 1000)
        session = MagicMock()
        session.post.side_effect = [MagicMock(status_code=200), MagicMock(status_code=500, text="failed")]
        fallback = MagicMock(spec=SparkSqlWriter)
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session), fallback=fallback)
        rows = [{"query": f"q{i}-" + "x" * 300} for i in range(4)]

        assert writer.write(METRICS_TABLE, rows) == 4

        first_request = json.loads(session.post.call_args_list[0].kwargs["data"])
        assert fallback.write.call_args.args == (METRICS_TABLE, rows[len(first_request):])

    def test_rows_already_sent_are_not_kept_when_the_fallback_fails(self, monkeypatch):
        monkeypatch.setattr(stats_emitter, "MAX_REQUEST_BYTES", 1000)
        session = MagicMock()
        session.post.side_effect = [MagicMock(status_code=200), MagicMock(status_code=500, text="failed")]
        fallback = MagicMock(spec=SparkSqlWriter)
        fallback.write.side_effect = Exception("access denied")
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session), fallback=fallback)
        batcher = StatsBatcher(batch_size=100)
        batcher.writer = writer
        for i in range(4):
            add_metric(batcher, query=f"q{i}-" + "x" * 300)

        batcher.flush_all()

        sent = len(json.loads(session.post.call_args_list[0].kwargs["data"]))
        assert [row["query"][:2] for row in batcher.metrics_batch] == [f"q{i}" for i in range(sent, 4)]
