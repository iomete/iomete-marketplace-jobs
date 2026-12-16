package com.iomete.cleanup.untrackedtablefolders.audit

import com.fasterxml.jackson.databind.ObjectMapper
import com.iomete.cleanup.untrackedtablefolders.audit.EventStreamAuditWriter.Companion.computeIngestUrl
import com.iomete.cleanup.untrackedtablefolders.spark.SparkSessionProvider
import com.sun.net.httpserver.HttpServer
import io.mockk.every
import io.mockk.mockk
import java.net.InetSocketAddress
import java.net.URI
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import scala.Option

/** A local stand-in for the event stream: answers each post with the next status and records what it got. */
class FakeEventStream : AutoCloseable {
    data class Request(val method: String, val path: String, val table: String?, val contentType: String?, val body: String, val protocol: String, val upgrade: String?)

    val requests = CopyOnWriteArrayList<Request>()
    private val statuses = ArrayDeque<Int>()

    /** How long each answer is held back. */
    @Volatile
    var delay: Duration = Duration.ZERO
    private val server: HttpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)

    init {
        server.createContext("/") { exchange ->
            requests +=
                Request(
                    method = exchange.requestMethod,
                    path = exchange.requestURI.path,
                    table = exchange.requestHeaders.getFirst("table"),
                    contentType = exchange.requestHeaders.getFirst("Content-Type"),
                    body = exchange.requestBody.readAllBytes().toString(Charsets.UTF_8),
                    protocol = exchange.protocol,
                    upgrade = exchange.requestHeaders.getFirst("Upgrade"),
                )
            if (!delay.isZero) Thread.sleep(delay.toMillis())
            val status = synchronized(statuses) { statuses.removeFirstOrNull() } ?: 200
            val body = (if (status == 200) """{"code":"OK"}""" else """{"code":"ERR","message":"status $status"}""").toByteArray()
            exchange.sendResponseHeaders(status, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        server.start()
    }

    fun answer(vararg status: Int) = synchronized(statuses) { statuses.addAll(status.toList()) }

    /** The URL iom-cluster would set: the event stream's /internal/ingest. */
    val internalIngestUrl: String get() = "http://127.0.0.1:${server.address.port}/internal/ingest"

    override fun close() = server.stop(0)
}

fun sparkWithConf(ingestUrl: String?): SparkSession {
    val spark = mockk<SparkSession>(relaxed = true)
    every { spark.conf().getOption(EventStreamAuditWriter.INGEST_URL_CONF) } returns Option.apply(ingestUrl)
    return spark
}

fun eventStreamWriter(spark: SparkSession): EventStreamAuditWriter =
    EventStreamAuditWriter().also { writer ->
        writer.sparkSessionProvider = mockk<SparkSessionProvider>().also { every { it.getOrCreate() } returns spark }
        writer.requestTimeout = Duration.ofSeconds(5)
        writer.sleeper = {}
    }

fun sampleAuditRecord(
    cutoffTime: Instant? = Instant.parse("2026-05-18T10:15:30.123456Z"),
    candidateFingerprints: Map<String, String>? = mapOf("s3a://bucket/db/a" to "fp-a"),
    databaseName: String = "sales",
    status: String = "SUCCESS",
): CleanupAuditRecord =
    CleanupAuditRecord(
        runId = "run-1",
        sparkAppId = "spark-app-1",
        runtimeComputeId = "compute-1",
        runtimeComputeNamespace = "ns",
        runtimeDomain = "domain",
        runtimeUser = "alice",
        externalJobId = "job-1",
        platformStartedBy = "bob",
        catalogName = "spark_catalog",
        databaseName = databaseName,
        operation = "DISCOVER_UNTRACKED_TABLE_FOLDERS",
        dryRun = false,
        deleteEnabled = true,
        olderThanHours = 72,
        cutoffTime = cutoffTime,
        maxCandidateFoldersPerDatabase = 1000,
        excludedPaths = listOf("s3a://bucket/keep"),
        status = status,
        statusReason = null,
        errorMessage = "can't \"quote\" \\ \$x",
        discoveredDatabaseLocation = "s3a://bucket/db",
        storageScanLocation = "s3a://bucket/db",
        activeTableCount = 3,
        unresolvedTableCount = 0,
        potentiallyUntrackedFolderCount = 1,
        storageFolderCount = 4,
        candidateFolderCount = 1,
        candidateObjectCount = 7,
        candidateTotalSizeBytes = null,
        deletedFolderCount = 1,
        deletedObjectCount = 7,
        deletedTotalSizeBytes = 1024,
        candidateFolders = listOf("s3a://bucket/db/a"),
        deletedFolders = listOf("s3a://bucket/db/a"),
        diagnosticDetails = mapOf("scan_plan_coverage" to "complete"),
        startTime = Instant.parse("2026-05-21T10:00:00.987654Z"),
        endTime = Instant.parse("2026-05-21T10:05:00.000999Z"),
        candidateFingerprints = candidateFingerprints,
        prevRunId = "run-0",
    )

class EventStreamAuditWriterTest {
    private val eventStream = FakeEventStream()
    private val mapper = ObjectMapper()

    @AfterEach
    fun stop() = eventStream.close()

    private fun writer(url: String? = eventStream.internalIngestUrl) = eventStreamWriter(sparkWithConf(url))

    @Suppress("UNCHECKED_CAST")
    private fun postedRow(): Map<String, Any?> = mapper.readValue(eventStream.requests.single().body, Map::class.java) as Map<String, Any?>

    @Test
    fun `posts one JSON row to compute ingest with the audit table header`() {
        assertEquals(EventStreamWrite.Written, writer().write(sampleAuditRecord()))

        val request = eventStream.requests.single()
        assertEquals("POST", request.method)
        assertEquals("/compute/ingest", request.path)
        assertEquals("spark_catalog.iomete_system_db.cleanup_untracked_table_folder_runs", request.table)
        assertEquals("application/json", request.contentType)
        assertEquals("HTTP/1.1", request.protocol)
        assertNull(request.upgrade)
    }

    @Test
    fun `the row's keys are exactly the audit table's columns, in table order`() {
        writer().write(sampleAuditRecord())

        assertEquals(CleanupAuditTableService.AUDIT_TABLE_COLUMNS.map { it.first }, postedRow().keys.toList())
    }

    @Test
    fun `timestamps are sent as epoch milliseconds`() {
        writer().write(sampleAuditRecord())

        val row = postedRow()
        assertEquals(Instant.parse("2026-05-18T10:15:30.123Z").toEpochMilli(), (row["cutoff_time"] as Number).toLong())
        assertEquals(Instant.parse("2026-05-21T10:00:00.987Z").toEpochMilli(), (row["start_time"] as Number).toLong())
        assertEquals(Instant.parse("2026-05-21T10:05:00Z").toEpochMilli(), (row["end_time"] as Number).toLong())
    }

    @Test
    fun `values keep their JSON types and text reads back exactly`() {
        writer().write(sampleAuditRecord(cutoffTime = null, candidateFingerprints = null))

        val row = postedRow()
        assertNull(row["cutoff_time"])
        assertTrue(row.containsKey("cutoff_time"))
        assertNull(row["candidate_fingerprints"])
        assertNull(row["candidate_total_size_bytes"])
        assertEquals(false, row["dry_run"])
        assertEquals(true, row["delete_enabled"])
        assertEquals(72, (row["older_than_hours"] as Number).toInt())
        assertEquals(1000, row["max_candidate_folders_per_database"])
        assertEquals(listOf("s3a://bucket/keep"), row["excluded_paths"])
        assertEquals(mapOf("scan_plan_coverage" to "complete"), row["diagnostic_details"])
        assertEquals("can't \"quote\" \\ \$x", row["error_message"])
        assertEquals("run-0", row["prev_run_id"])
    }

    @Test
    fun `fingerprints are sent as a map`() {
        writer().write(sampleAuditRecord())

        assertEquals(mapOf("s3a://bucket/db/a" to "fp-a"), postedRow()["candidate_fingerprints"])
    }

    @Test
    fun `a lone surrogate is sent as a question mark instead of failing`() {
        writer().write(sampleAuditRecord(databaseName = "db\uD800x"))

        assertEquals("db?x", postedRow()["database_name"])
    }

    @Test
    fun `a missing route, a closed table or a refused caller means the event stream is unavailable`() {
        listOf(404, 403, 401, 405).forEach { status ->
            eventStream.answer(status)
            assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer().write(sampleAuditRecord()), "HTTP $status")
        }
    }

    @Test
    fun `a connection error means the event stream is unavailable`() {
        val closedPort = eventStream.internalIngestUrl
        eventStream.close()

        assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer(closedPort).write(sampleAuditRecord()))
    }

    @Test
    fun `a request that times out after it went out is refused, not written another way`() {
        eventStream.delay = Duration.ofSeconds(2)
        val writer = writer().also { it.requestTimeout = Duration.ofMillis(200) }

        assertInstanceOf(EventStreamWrite.Refused::class.java, writer.write(sampleAuditRecord()))
    }

    @Test
    fun `the probe posts an empty batch to the audit table and reads the answer like a row's`() {
        assertEquals(EventStreamWrite.Written, writer().probe())
        eventStream.answer(404)
        assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer().probe())

        assertEquals(listOf("[]", "[]"), eventStream.requests.map { it.body })
        assertTrue(eventStream.requests.all { it.path == "/compute/ingest" && it.table == CleanupAuditTableService.AUDIT_TABLE_NAME })
    }

    @Test
    fun `no configured URL means the event stream is unavailable`() {
        assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer(url = null).write(sampleAuditRecord()))
        assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer(url = " ").write(sampleAuditRecord()))
        assertInstanceOf(EventStreamWrite.Unavailable::class.java, writer(url = "not a url").write(sampleAuditRecord()))
        assertTrue(eventStream.requests.isEmpty())
    }

    @Test
    fun `any other error answer is a refusal`() {
        listOf(400, 500).forEach { status ->
            eventStream.answer(status)
            assertInstanceOf(EventStreamWrite.Refused::class.java, writer().write(sampleAuditRecord()), "HTTP $status")
        }
    }

    @Test
    fun `an overloaded event stream is asked again, at most three times`() {
        eventStream.answer(503, 503)
        assertEquals(EventStreamWrite.Written, writer().write(sampleAuditRecord()))
        assertEquals(3, eventStream.requests.size)

        eventStream.requests.clear()
        eventStream.answer(503, 503, 503)
        assertInstanceOf(EventStreamWrite.Refused::class.java, writer().write(sampleAuditRecord()))
        assertEquals(3, eventStream.requests.size)
    }

    @Test
    fun `the internal ingest path is replaced by compute ingest, through the gateway or directly`() {
        assertEquals(
            URI("http://iom-event-stream.ns.svc.cluster.local:4444/compute/ingest"),
            computeIngestUrl("http://iom-event-stream.ns.svc.cluster.local:4444/internal/ingest"),
        )
        assertEquals(URI("https://gw.example:8082/compute/ingest"), computeIngestUrl(" https://gw.example:8082/internal/ingest/ "))
        assertEquals(URI("http://gw/prefix/compute/ingest?a=b"), computeIngestUrl("http://gw/prefix/internal/ingest?a=b"))
        assertEquals(URI("http://gw/compute/ingest"), computeIngestUrl("http://gw/compute/ingest"))
    }
}
