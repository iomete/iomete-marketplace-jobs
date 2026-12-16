import logging
import time
from datetime import datetime, timezone, timedelta
from functools import wraps
from threading import Lock
from typing import List, Dict, Any, Optional

import requests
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


class EventStreamUnavailable(Exception):
    """The event stream cannot take this job's rows on this platform."""


class EventStreamWriter:
    """Writes rows to the system tables through the event stream, which does not go through Ranger."""

    def __init__(self, url: str, session: Optional[requests.Session] = None):
        self.url = url
        self.session = session or requests.Session()

    def write(self, table: str, rows: List[Dict[str, Any]]):
        try:
            response = self.session.post(
                self.url,
                json=[to_event(row) for row in rows],
                headers={"table": table},
                timeout=INGEST_TIMEOUT_SECONDS,
            )
        except requests.ConnectionError as e:
            raise EventStreamUnavailable(f"cannot reach {self.url}: {e}") from e

        if response.status_code in UNAVAILABLE_STATUSES:
            raise EventStreamUnavailable(f"{self.url} answered {response.status_code}: {response.text[:200]}")
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"{self.url} answered {response.status_code}: {response.text[:200]}")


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
        df = self.spark.createDataFrame(rows, schema=schema)
        df.write.mode("append").insertInto(table)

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
        self._warned = False
        if event_stream is None:
            self._warn_fallback(f"{INGEST_URL_CONF} is not set")

    def write(self, table: str, rows: List[Dict[str, Any]]) -> bool:
        """Writes the rows; False when neither path took them."""
        if self.event_stream is not None:
            try:
                self.event_stream.write(table, rows)
                return True
            except EventStreamUnavailable as e:
                # Same answer for every later batch: stop asking.
                self.event_stream = None
                self._warn_fallback(str(e))
            except Exception as e:
                # Maybe passing (overload, a timeout): this batch only.
                self._warn_fallback(f"this batch failed: {e}")

        try:
            self.fallback.write(table, rows)
            return True
        except Exception as e:
            logger.error(f"Could not write {len(rows)} stats records to {table}: {e}")
            return False

    def _warn_fallback(self, reason: str):
        if self._warned:
            logger.info(f"Writing stats through Spark SQL: {reason}")
            return
        self._warned = True
        logger.warning(f"Writing stats through Spark SQL instead of the event stream ({COMPUTE_INGEST_PATH}): {reason}. "
                       f"This path stops working once the system database is closed to users.")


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

        if self.writer.write(table, list(batch)):
            logger.info(f"Flushed {len(batch)} {kind} records to {table}")
            batch.clear()
        # Otherwise keep the batch for the next flush.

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
