import json
import logging
import time
from datetime import datetime, timezone, timedelta
from functools import wraps
from threading import Lock
from typing import List, Dict, Any, Optional

import requests
import urllib3
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, MapType

from config import TableMetadata
from data_compaction_job.constants import StatsDefaults

logger = logging.getLogger(__name__)

SYSTEM_DATABASE = "spark_catalog.iomete_system_db"
METRICS_TABLE = f"{SYSTEM_DATABASE}.table_optimisation_run_metrics"
ERRORS_TABLE = f"{SYSTEM_DATABASE}.table_optimisation_run_errors"

# Set by iom-cluster; ends in /internal/ingest. Spark's own audit log writes there too.
INGEST_URL_CONF = "spark.iomete.audit.log.service.url"
INTERNAL_INGEST_PATH = "/internal/ingest"
COMPUTE_INGEST_PATH = "/compute/ingest"
INGEST_TIMEOUT_SECONDS = (5, 30)
# The event stream refuses a body over 5 MB; one batch of orphan-file rows can be bigger.
MAX_REQUEST_BYTES = 4 * 1024 * 1024
# Passing failures in a row after which the event stream is not asked again in this run.
MAX_CONSECUTIVE_FAILURES = 3
# The event stream answers 503 when it is overloaded: asked up to three times, 2 s and then 4 s apart, as the
# cleanup job does.
OVERLOADED_STATUS = 503
MAX_ATTEMPTS = 3
OVERLOADED_RETRY_DELAY_SECONDS = 2

# The platform has no /compute/ingest or does not let this job write: every later request would fail alike.
UNAVAILABLE_STATUSES = {401, 403, 404, 405}

METRICS_SCHEMA = StructType([
    StructField("spark_app_id", StringType(), True),
    StructField("catalog_name", StringType(), True),
    StructField("database_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("query", StringType(), True),
    StructField("metrics", MapType(StringType(), StringType()), True),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True)
])

ERRORS_SCHEMA = StructType([
    StructField("spark_app_id", StringType(), True),
    StructField("catalog_name", StringType(), True),
    StructField("database_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("error", StringType(), True),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True)
])

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def compute_ingest_url(configured_url: Optional[str]) -> Optional[str]:
    """The event stream's /compute/ingest URL, from the /internal/ingest URL iom-cluster gives Spark.

    The gateway reroutes /internal/ingest to /compute/ingest, but a URL that reaches the event stream
    directly would not be rerouted, so the path is swapped here.
    """
    if not configured_url or not configured_url.strip():
        return None
    url = configured_url.strip().rstrip("/")
    if url.endswith(INTERNAL_INGEST_PATH):
        url = url[:-len(INTERNAL_INGEST_PATH)] + COMPUTE_INGEST_PATH
    return url


def _epoch_millis(value: datetime) -> int:
    """The event stream stores timestamps as epoch milliseconds."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return (value - _EPOCH) // timedelta(milliseconds=1)


def to_event(row: Dict[str, Any]) -> Dict[str, Any]:
    """A batched row as the event stream takes it: column names as keys, timestamps as epoch millis."""
    return {key: _epoch_millis(value) if isinstance(value, datetime) else value for key, value in row.items()}


class EventStreamError(Exception):
    """A request to the event stream failed.

    `sent` rows from the start of the batch were taken before it. `lasting` means every later request
    would fail alike: the platform has no /compute/ingest, or does not let this job write.
    """

    def __init__(self, message: str, lasting: bool = False, sent: int = 0):
        super().__init__(message)
        self.lasting = lasting
        self.sent = sent


def _request_bodies(events: List[Dict[str, Any]]):
    """JSON array bodies of whole events, each under MAX_REQUEST_BYTES unless one event alone is larger.

    Yields (body, number of events in it).
    """
    parts: List[bytes] = []
    size = 2
    for event in events:
        part = json.dumps(event, separators=(",", ":")).encode("utf-8")
        if parts and size + len(part) + 1 > MAX_REQUEST_BYTES:
            yield b"[" + b",".join(parts) + b"]", len(parts)
            parts, size = [], 2
        parts.append(part)
        size += len(part) + 1
    if parts:
        yield b"[" + b",".join(parts) + b"]", len(parts)


def _never_connected(error: BaseException) -> bool:
    """Whether the connection never opened: refused, unknown host or a connect timeout.

    requests raises ConnectionError after the request went out too, for a reset or a close without an answer;
    then the event stream may have taken the rows. Only the log message tells the two apart: either is a passing
    failure, since an event stream pod that is restarting refuses connections for a moment.
    """
    pending: List[BaseException] = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, (requests.exceptions.ConnectTimeout, urllib3.exceptions.NewConnectionError,
                                urllib3.exceptions.ConnectTimeoutError)):
            return True
        # requests wraps urllib3's MaxRetryError, whose reason is the error that ended the connect.
        linked = [current.__cause__, current.__context__, getattr(current, "reason", None), *current.args]
        pending.extend(e for e in linked if isinstance(e, BaseException))
    return False


class EventStreamWriter:
    """Writes rows to the system tables through the event stream, which does not go through Ranger."""

    def __init__(self, url: str, session: Optional[requests.Session] = None, sleep=time.sleep):
        self.url = url
        self.session = session or requests.Session()
        self.sleep = sleep

    def write(self, table: str, rows: List[Dict[str, Any]]):
        """Sends the rows in order, in as many requests as the size limit needs. Raises EventStreamError."""
        sent = 0
        for body, count in _request_bodies([to_event(row) for row in rows]):
            try:
                self._post(table, body)
            except EventStreamError as e:
                e.sent = sent
                raise
            sent += count

    def _post(self, table: str, body: bytes):
        for attempt in range(1, MAX_ATTEMPTS + 1):
            response = self._send(table, body)
            if 200 <= response.status_code < 300:
                return
            if response.status_code == OVERLOADED_STATUS and attempt < MAX_ATTEMPTS:
                self.sleep(OVERLOADED_RETRY_DELAY_SECONDS * attempt)
                continue
            raise EventStreamError(f"{self.url} answered {response.status_code}: {response.text[:200]}",
                                   lasting=response.status_code in UNAVAILABLE_STATUSES)

    def _send(self, table: str, body: bytes) -> requests.Response:
        try:
            return self.session.post(
                self.url,
                data=body,
                headers={"table": table, "Content-Type": "application/json"},
                timeout=INGEST_TIMEOUT_SECONDS,
            )
        except (requests.exceptions.InvalidURL, requests.exceptions.MissingSchema,
                requests.exceptions.InvalidSchema) as e:
            raise EventStreamError(f"cannot post to {self.url}: {e}", lasting=True) from e
        except requests.RequestException as e:
            if _never_connected(e):
                raise EventStreamError(f"cannot connect to {self.url}: {e}") from e
            raise EventStreamError(f"no answer from {self.url}: {e}") from e


class SparkSqlWriter:
    """Today's path, for platforms without /compute/ingest or without the platform-created tables.

    It goes through Ranger as the running user. Remove it once the system database is closed to users (PLA-2372).
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._tables_ensured = False

    def write(self, table: str, rows: List[Dict[str, Any]]):
        self._ensure_tables()
        schema = METRICS_SCHEMA if table == METRICS_TABLE else ERRORS_SCHEMA
        try:
            df = self.spark.createDataFrame(rows, schema=schema)
            df.write.mode("append").insertInto(table)
        except Exception:
            # Maybe a create failed for a passing reason: prepare the tables again on the next flush.
            self._tables_ensured = False
            raise

    def _ensure_tables(self):
        if self._tables_ensured:
            return
        for statement in _CREATE_STATEMENTS:
            try:
                self.spark.sql(statement)
            except Exception as e:
                # The table may exist already and the user may not alter it; the insert says whether it works.
                logger.warning(f"Could not prepare the stats tables, statement={statement.split('(')[0].strip()}, error={e}")
        self._tables_ensured = True


_CREATE_STATEMENTS = [
    f"create DATABASE IF NOT EXISTS {SYSTEM_DATABASE}",
    f"""create TABLE IF NOT EXISTS {METRICS_TABLE} (
  spark_app_id VARCHAR(255),
  catalog_name VARCHAR(255),
  database_name VARCHAR(255),
  table_name VARCHAR(255),
  operation VARCHAR(50),
  query STRING,
  metrics MAP<STRING, STRING>,
  start_time TIMESTAMP,
  end_time TIMESTAMP
  )
  PARTITIONED BY (days(start_time))
  TBLPROPERTIES (
  'commit.retry.num-retries' = '200'
  )""",
    f"""create TABLE IF NOT EXISTS {ERRORS_TABLE}(
  spark_app_id VARCHAR(255),
  catalog_name VARCHAR(255),
  database_name VARCHAR(255),
  table_name VARCHAR(255),
  operation VARCHAR(50),
  error STRING,
  start_time TIMESTAMP,
  end_time TIMESTAMP
  )
  PARTITIONED BY (days(start_time))
  TBLPROPERTIES (
  'commit.retry.num-retries' = '200'
  )""",
    f"ALTER TABLE {METRICS_TABLE} SET TBLPROPERTIES ('commit.retry.num-retries' = '200')",
    f"ALTER TABLE {ERRORS_TABLE} SET TBLPROPERTIES ('commit.retry.num-retries' = '200')",
]


class StatsWriter:
    """Sends each batch to the event stream and falls back to Spark SQL where the platform cannot take it.

    Never raises: emitting stats must not fail a compaction.
    """

    def __init__(self, spark: SparkSession, event_stream: Optional[EventStreamWriter],
                 fallback: Optional[SparkSqlWriter] = None):
        self.event_stream = event_stream
        self.fallback = fallback or SparkSqlWriter(spark)
        self._consecutive_failures = 0
        self._warned_batch = False
        if event_stream is None:
            self._stop_using_event_stream(f"{INGEST_URL_CONF} is not set")

    def write(self, table: str, rows: List[Dict[str, Any]]) -> int:
        """Writes the rows; returns how many, from the start of the list, either path took."""
        sent = 0
        if self.event_stream is not None:
            try:
                self.event_stream.write(table, rows)
                self._consecutive_failures = 0
                return len(rows)
            except EventStreamError as e:
                sent = e.sent
                self._event_stream_failed(str(e), e.lasting)
            except Exception as e:
                self._event_stream_failed(str(e), lasting=False)

        try:
            self.fallback.write(table, rows[sent:])
            return len(rows)
        except Exception as e:
            logger.error(f"Could not write {len(rows) - sent} stats records to {table}: {e}")
            return sent

    def _event_stream_failed(self, reason: str, lasting: bool):
        self._consecutive_failures += 1
        if lasting or self._consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
            # Every later batch would fail alike, or wait for a timeout while compaction threads queue on the lock.
            self._stop_using_event_stream(reason)
        elif not self._warned_batch:
            self._warned_batch = True
            logger.warning(f"A stats batch went through Spark SQL instead of the event stream: {reason}")
        else:
            logger.info(f"A stats batch went through Spark SQL instead of the event stream: {reason}")

    def _stop_using_event_stream(self, reason: str):
        self.event_stream = None
        logger.warning(f"Writing stats through Spark SQL instead of the event stream ({COMPUTE_INGEST_PATH}) "
                       f"for the rest of the run: {reason}. This path stops working once the system database "
                       f"is closed to users.")


def create_stats_writer(spark: SparkSession) -> StatsWriter:
    try:
        configured_url = spark.conf.get(INGEST_URL_CONF, None)
    except Exception as e:
        logger.warning(f"Could not read {INGEST_URL_CONF}: {e}")
        configured_url = None
    url = compute_ingest_url(configured_url)
    return StatsWriter(spark, EventStreamWriter(url) if url else None)


class StatsBatcher:

    def __init__(self, batch_size: int = StatsDefaults.BATCH_SIZE,
                 max_files_per_record: int = StatsDefaults.MAX_FILES_PER_RECORD):
        self.batch_size = batch_size
        self.metrics_batch: List[Dict[str, Any]] = []
        self.errors_batch: List[Dict[str, Any]] = []
        self.lock = Lock()
        self.max_files_per_record = max_files_per_record
        self.spark_app_id: str = None
        self.writer: Optional[StatsWriter] = None

    def add_metric(self, spark_app_id: str, table_metadata: TableMetadata,
                   operation: str, query: str, metrics: Dict[str, str],
                   start_time: datetime, end_time: datetime):
        with self.lock:
            self.metrics_batch.append({
                'spark_app_id': spark_app_id,
                'catalog_name': table_metadata.catalog,
                'database_name': table_metadata.database,
                'table_name': table_metadata.table,
                'operation': operation,
                'query': query,
                'metrics': metrics,
                'start_time': start_time,
                'end_time': end_time
            })

            if len(self.metrics_batch) >= self.batch_size:
                self._flush_metrics_batch()

    def add_error(self, spark_app_id: str, table_metadata: TableMetadata, operation: str, error: str,
                  start_time: datetime, end_time: datetime):
        with self.lock:
            self.errors_batch.append({
                'spark_app_id': spark_app_id,
                'catalog_name': table_metadata.catalog,
                'database_name': table_metadata.database,
                'table_name': table_metadata.table,
                'operation': operation,
                'error': error,
                'start_time': start_time,
                'end_time': end_time
            })

            if len(self.errors_batch) >= self.batch_size:
                self._flush_errors_batch()

    def _flush_metrics_batch(self):
        self._flush(self.metrics_batch, METRICS_TABLE, "metric")

    def _flush_errors_batch(self):
        self._flush(self.errors_batch, ERRORS_TABLE, "error")

    def _flush(self, batch: List[Dict[str, Any]], table: str, kind: str):
        if not batch or self.writer is None:
            return

        written = self.writer.write(table, list(batch))
        if written:
            logger.info(f"Flushed {written} {kind} records to {table}")
            del batch[:written]
        # The rest stays for the next flush.

    def flush_all(self):
        """Flush all remaining records in both batches."""
        with self.lock:
            if self.metrics_batch:
                self._flush_metrics_batch()
            if self.errors_batch:
                self._flush_errors_batch()

    def set_spark_session(self, spark: SparkSession):
        """Set the Spark session for database operations."""
        self.spark = spark

        try:
            self.spark_app_id = spark.sparkContext.applicationId
        except Exception as e:
            logger.error(f"Could not retrieve Spark application ID: {e}")
            self.spark_app_id = "unknown"


# Global batcher instance
_stats_batcher = StatsBatcher()


def _add_orphan_files_metrics(removed_files: List[str], args, operation: str, sql: str, start_time: float,
                              end_time: float):
    """Helper function to handle orphan files metrics with unified chunking logic."""
    total_files = len(removed_files)
    chunk_size = _stats_batcher.max_files_per_record

    # Handle empty list case - still need to record the metric
    if total_files == 0:
        metrics_map = {
            'removed file count': '0',
            'removed files': ''
        }

        _stats_batcher.add_metric(
            spark_app_id=_stats_batcher.spark_app_id,
            table_metadata=args[1],
            operation=operation,
            query=sql,
            metrics=metrics_map,
            start_time=datetime.fromtimestamp(start_time, timezone.utc),
            end_time=datetime.fromtimestamp(end_time, timezone.utc)
        )
        return

    total_chunks = (total_files + chunk_size - 1) // chunk_size

    for chunk_idx, start_idx in enumerate(range(0, total_files, chunk_size)):
        chunk_files = removed_files[start_idx:start_idx + chunk_size]

        metrics_map = {
            'removed file count': str(total_files),
            'removed files': ',\n'.join(chunk_files)
        }

        # Add chunk info only if there are multiple chunks
        if total_chunks > 1:
            metrics_map['chunk number'] = f"{chunk_idx + 1}/{total_chunks}"

        _stats_batcher.add_metric(
            spark_app_id=_stats_batcher.spark_app_id,
            table_metadata=args[1],
            operation=operation,
            query=sql,
            metrics=metrics_map,
            start_time=datetime.fromtimestamp(start_time, timezone.utc),
            end_time=datetime.fromtimestamp(end_time, timezone.utc)
        )


def emit_stats(operation: str):
    """Emits metric for the table optimisation operation that is being performed."""

    def decorator(func):

        @wraps(func)
        def wrapper_func(*args, **kwargs):
            # pre-execute
            start_time = time.time()

            # execute
            try:
                metrics, sql = func(*args, **kwargs)

            except Exception as e:
                # post-execute error scenario
                end_time = time.time()

                _stats_batcher.add_error(
                    spark_app_id=_stats_batcher.spark_app_id,
                    table_metadata=args[1],
                    operation=operation,
                    error=str(e),
                    start_time=datetime.fromtimestamp(start_time, timezone.utc),
                    end_time=datetime.fromtimestamp(end_time, timezone.utc)
                )
                logger.error(f"[{args[1].database}.{args[1].table}] Error running {operation} on table, error={e}")
            else:
                # post-execute happy scenario
                end_time = time.time()

                if operation == "REMOVE_ORPHAN_FILES":
                    removed_files = [row['orphan_file_location'] for row in metrics]
                    _add_orphan_files_metrics(removed_files, args, operation, sql, start_time, end_time)
                    return
                else:
                    metrics_map = {key: str(value) for key, value in metrics[0].asDict().items()}

                _stats_batcher.add_metric(
                    spark_app_id=_stats_batcher.spark_app_id,
                    table_metadata=args[1],
                    operation=operation,
                    query=sql,
                    metrics=metrics_map,
                    start_time=datetime.fromtimestamp(start_time, timezone.utc),
                    end_time=datetime.fromtimestamp(end_time, timezone.utc)
                )

        return wrapper_func

    return decorator


def init_emitter(spark: SparkSession, batch_size: int = StatsDefaults.BATCH_SIZE,
                 max_files_per_record: int = StatsDefaults.MAX_FILES_PER_RECORD):
    global _stats_batcher
    _stats_batcher = StatsBatcher(batch_size=batch_size, max_files_per_record=max_files_per_record)
    _stats_batcher.set_spark_session(spark)
    # The platform creates the stats tables (iom-rest-catalog); the fallback creates them only where it did not.
    _stats_batcher.writer = create_stats_writer(spark)


def close_emitter(spark: SparkSession):
    global _stats_batcher
    if _stats_batcher:
        _stats_batcher.flush_all()
        logger.info("Stats emitter closed and all batches flushed")
