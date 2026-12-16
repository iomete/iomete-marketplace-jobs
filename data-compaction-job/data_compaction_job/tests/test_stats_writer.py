"""Stats go to the event stream's /compute/ingest, and to Spark SQL only where the platform cannot take them."""

import json
import logging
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
        self.requests = []
        stream = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                stream.requests.append({
                    "path": self.path,
                    "table": self.headers["table"],
                    "content_type": self.headers["Content-Type"],
                    "body": json.loads(body),
                })
                self.send_response(stream.status)
                self.send_header("Content-Length", "0")
                self.end_headers()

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
            close_emitter(spark)

        # Asked once; the next batch goes straight to Spark SQL.
        assert len(stream.requests) == 1
        self.assert_written_through_spark_sql(spark)
        assert len(fallback_warnings(caplog)) == 1

    def test_an_unreachable_event_stream_writes_through_spark_sql(self, caplog):
        with EventStream() as stream:
            url = stream.internal_url
        # The server is gone: connection refused.
        spark = spark_with(url)
        init_emitter(spark, batch_size=1)
        with caplog.at_level(logging.WARNING):
            add_metric(stats_emitter._stats_batcher)
            add_error(stats_emitter._stats_batcher)
        close_emitter(spark)

        self.assert_written_through_spark_sql(spark)
        assert len(fallback_warnings(caplog)) == 1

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
        with EventStream(status=503) as stream:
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


class TestEventStreamWriter:

    def test_a_timeout_is_a_passing_failure(self):
        session = MagicMock()
        session.post.side_effect = requests.Timeout("slow")
        writer = StatsWriter(MagicMock(), EventStreamWriter("http://x/compute/ingest", session),
                             fallback=MagicMock(spec=SparkSqlWriter))

        assert writer.write(METRICS_TABLE, [{"start_time": START}]) is True
        assert writer.event_stream is not None
        writer.fallback.write.assert_called_once()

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

        assert session.post.call_args.kwargs["json"] == [{"start_time": START_MILLIS}]

    def test_a_batcher_without_a_writer_keeps_its_rows(self):
        batcher = StatsBatcher(batch_size=1)
        add_metric(batcher)
        assert len(batcher.metrics_batch) == 1
