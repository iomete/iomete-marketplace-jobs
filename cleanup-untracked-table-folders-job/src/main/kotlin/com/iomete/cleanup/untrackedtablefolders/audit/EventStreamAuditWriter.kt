package com.iomete.cleanup.untrackedtablefolders.audit

import com.fasterxml.jackson.databind.ObjectMapper
import com.iomete.cleanup.untrackedtablefolders.logging.SafeText
import com.iomete.cleanup.untrackedtablefolders.spark.SparkSessionProvider
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.io.IOException
import java.net.ConnectException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/** What one post of an audit row to the event stream came to. */
sealed interface EventStreamWrite {
    /** The event stream took the row: it is on the event stream's disk and reaches the table later. */
    object Written : EventStreamWrite

    /** This platform cannot take the row through the event stream, so it is written with Spark SQL instead. */
    data class Unavailable(val reason: String) : EventStreamWrite

    /** The event stream refused the row, or gave no answer after the request went out. It is not written another way. */
    data class Refused(val reason: String) : EventStreamWrite
}

/**
 * Posts audit rows to the event stream's `/compute/ingest`, which writes them to the audit table with platform
 * credentials. A write this way does not go through Ranger as the job's user, so it keeps working once users are
 * denied `iomete_system_db` (PLA-2372, ADR-0031).
 */
@ApplicationScoped
class EventStreamAuditWriter {
    @Inject
    lateinit var sparkSessionProvider: SparkSessionProvider

    internal var httpClient: HttpClient = HttpClient.newBuilder()
            // HTTP/2 over plain http would send an h2c upgrade with every POST, which a proxy may pass on.
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(CONNECT_TIMEOUT)
            .build()
    internal var requestTimeout: Duration = REQUEST_TIMEOUT
    internal var retryDelay: Duration = OVERLOADED_RETRY_DELAY
    internal var sleeper: (Duration) -> Unit = { Thread.sleep(it.toMillis()) }

    private val objectMapper = ObjectMapper()

    /** Where rows are posted, or why there is nowhere to post them. */
    fun ingestUrl(): Result<URI> {
        val configured =
            sparkSessionProvider.getOrCreate().conf().getOption(INGEST_URL_CONF).let { if (it.isDefined) it.get() else null }
                ?.takeIf { it.isNotBlank() }
                ?: return Result.failure(IllegalStateException("Spark config $INGEST_URL_CONF is not set"))
        return runCatching { computeIngestUrl(configured) }
    }

    fun write(record: CleanupAuditRecord): EventStreamWrite = post(body(record))

    /**
     * Whether the event stream would take this table's rows, asked without writing one. An empty array goes through
     * the same caller, table and schema checks as a row (`/compute/ingest` answers 403 for a table not open to
     * compute and 404 for one that does not exist) and stores nothing.
     */
    fun probe(): EventStreamWrite = post(EMPTY_BATCH)

    private fun post(body: ByteArray): EventStreamWrite {
        val url = ingestUrl().getOrElse { return EventStreamWrite.Unavailable(SafeText.errorMessage(it)) }
        val request =
            HttpRequest.newBuilder(url)
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .header(TABLE_HEADER, CleanupAuditTableService.AUDIT_TABLE_NAME)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build()

        var attempt = 1
        while (true) {
            val response =
                try {
                    httpClient.send(request, HttpResponse.BodyHandlers.ofString())
                } catch (error: IOException) {
                    // Only a connection that never opened says the event stream is not there. After the request went
                    // out, a timeout or reset may follow a row the event stream took, and writing it again with Spark
                    // SQL would store it twice and move the rest of the run onto a path that the lock denies.
                    return if (neverConnected(error)) {
                        EventStreamWrite.Unavailable("could not connect to $url: ${SafeText.errorMessage(error)}")
                    } else {
                        EventStreamWrite.Refused("no answer from $url: ${SafeText.errorMessage(error)}")
                    }
                }
            val status = response.statusCode()
            when {
                status in 200..299 -> return EventStreamWrite.Written
                status in UNAVAILABLE_STATUSES ->
                    return EventStreamWrite.Unavailable("$url answered HTTP $status: ${SafeText.text(response.body().orEmpty(), MAX_BODY_IN_MESSAGE)}")
                status == HTTP_OVERLOADED && attempt < MAX_ATTEMPTS -> {
                    sleeper(retryDelay.multipliedBy(attempt.toLong()))
                    attempt++
                }
                else -> return EventStreamWrite.Refused("$url answered HTTP $status: ${SafeText.text(response.body().orEmpty(), MAX_BODY_IN_MESSAGE)}")
            }
        }
    }

    private fun neverConnected(error: IOException): Boolean =
        generateSequence<Throwable>(error) { it.cause }.take(5).any { it is ConnectException || it is HttpConnectTimeoutException }

    internal fun body(record: CleanupAuditRecord): ByteArray =
        // Written to a String first, so a lone surrogate becomes '?' in UTF-8, as Spark stores it, instead of failing.
        objectMapper.writeValueAsString(row(record)).toByteArray(Charsets.UTF_8)

    companion object {
        const val INGEST_URL_CONF = "spark.iomete.audit.log.service.url"
        const val TABLE_HEADER = "table"
        const val INTERNAL_INGEST_PATH = "/internal/ingest"
        const val COMPUTE_INGEST_PATH = "/compute/ingest"

        private val CONNECT_TIMEOUT: Duration = Duration.ofSeconds(10)
        private val REQUEST_TIMEOUT: Duration = Duration.ofSeconds(30)
        private val OVERLOADED_RETRY_DELAY: Duration = Duration.ofSeconds(2)
        private const val HTTP_OVERLOADED = 503
        private const val MAX_ATTEMPTS = 3
        private const val MAX_BODY_IN_MESSAGE = 500
        private val EMPTY_BATCH = "[]".toByteArray(Charsets.UTF_8)

        // 404: no /compute/ingest (event stream before rust-monorepo#478, or a gateway without the route), or no
        // table yet. 403: the table is not open to compute. 401: the event stream does not accept this caller, as on
        // a single-cluster install whose event stream enforces internal auth. 405: a proxy that knows no such route.
        private val UNAVAILABLE_STATUSES = setOf(401, 403, 404, 405)

        /**
         * iom-cluster sets the URL to the event stream's `/internal/ingest`, directly on a single-cluster install and
         * through the data plane gateway otherwise. Both serve `/compute/ingest`, the only one that takes job tables
         * from Spark, so that path is posted to directly; it does not depend on the gateway's reroute.
         */
        internal fun computeIngestUrl(configured: String): URI {
            val uri = URI(configured.trim())
            require(uri.scheme.equals("http", ignoreCase = true) || uri.scheme.equals("https", ignoreCase = true)) {
                "$INGEST_URL_CONF is not an http(s) URL"
            }
            val path = uri.rawPath.orEmpty().trimEnd('/')
            val computePath =
                if (path.endsWith(INTERNAL_INGEST_PATH)) path.removeSuffix(INTERNAL_INGEST_PATH) + COMPUTE_INGEST_PATH else path
            requireNotNull(uri.rawAuthority) { "$INGEST_URL_CONF has no host" }
            return URI("${uri.scheme}://${uri.rawAuthority}$computePath${uri.rawQuery?.let { "?$it" }.orEmpty()}")
        }

        /**
         * One row as the event stream takes it: the table's column names as keys. The event stream stores timestamp
         * columns as epoch milliseconds and takes a JSON number as one, so times are sent that way. The SQL path kept
         * microseconds; the history checks compare times in hours, so the lost digits change nothing.
         */
        internal fun row(record: CleanupAuditRecord): Map<String, Any?> =
            linkedMapOf(
                "run_id" to record.runId,
                "spark_app_id" to record.sparkAppId,
                "runtime_compute_id" to record.runtimeComputeId,
                "runtime_compute_namespace" to record.runtimeComputeNamespace,
                "runtime_domain" to record.runtimeDomain,
                "runtime_user" to record.runtimeUser,
                "external_job_id" to record.externalJobId,
                "platform_started_by" to record.platformStartedBy,
                "catalog_name" to record.catalogName,
                "database_name" to record.databaseName,
                "operation" to record.operation,
                "dry_run" to record.dryRun,
                "delete_enabled" to record.deleteEnabled,
                "older_than_hours" to record.olderThanHours,
                "cutoff_time" to record.cutoffTime?.toEpochMilli(),
                "max_candidate_folders_per_database" to record.maxCandidateFoldersPerDatabase,
                "excluded_paths" to record.excludedPaths,
                "status" to record.status,
                "status_reason" to record.statusReason,
                "error_message" to record.errorMessage,
                "discovered_database_location" to record.discoveredDatabaseLocation,
                "storage_scan_location" to record.storageScanLocation,
                "active_table_count" to record.activeTableCount,
                "unresolved_table_count" to record.unresolvedTableCount,
                "potentially_untracked_folder_count" to record.potentiallyUntrackedFolderCount,
                "storage_folder_count" to record.storageFolderCount,
                "candidate_folder_count" to record.candidateFolderCount,
                "candidate_object_count" to record.candidateObjectCount,
                "candidate_total_size_bytes" to record.candidateTotalSizeBytes,
                "deleted_folder_count" to record.deletedFolderCount,
                "deleted_object_count" to record.deletedObjectCount,
                "deleted_total_size_bytes" to record.deletedTotalSizeBytes,
                "candidate_folders" to record.candidateFolders,
                "deleted_folders" to record.deletedFolders,
                "diagnostic_details" to record.diagnosticDetails,
                "start_time" to record.startTime.toEpochMilli(),
                "end_time" to record.endTime.toEpochMilli(),
                "candidate_fingerprints" to record.candidateFingerprints,
                "prev_run_id" to record.prevRunId,
            )
    }
}
