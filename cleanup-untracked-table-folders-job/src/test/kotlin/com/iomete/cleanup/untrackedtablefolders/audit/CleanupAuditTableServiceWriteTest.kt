package com.iomete.cleanup.untrackedtablefolders.audit

import com.iomete.cleanup.untrackedtablefolders.logging.CapturedLog
import com.iomete.cleanup.untrackedtablefolders.logging.capturingLogs
import com.iomete.cleanup.untrackedtablefolders.spark.SparkSessionProvider
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import java.time.Duration
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import org.jboss.logging.Logger
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class CleanupAuditTableServiceWriteTest {
    private val eventStream = FakeEventStream()
    private val sqlStatements = mutableListOf<String>()

    @AfterEach
    fun stop() = eventStream.close()

    private fun spark(
        ingestUrl: String? = eventStream.internalIngestUrl,
        tableColumns: List<String> = CleanupAuditTableService.AUDIT_TABLE_COLUMNS.map { it.first },
        intentCounts: List<Long> = listOf(1L),
    ): SparkSession {
        val spark = sparkWithConf(ingestUrl)
        every { spark.sql(any()) } answers {
            sqlStatements += firstArg<String>()
            mockk(relaxed = true)
        }
        val table = mockk<Dataset<Row>>(relaxed = true)
        every { table.schema() } returns StructType.fromDDL(tableColumns.joinToString(", ") { "$it STRING" })
        every { table.where(any<org.apache.spark.sql.Column>()).count() } returnsMany intentCounts
        every { spark.table(CleanupAuditTableService.AUDIT_TABLE_NAME) } returns table
        return spark
    }

    private fun service(spark: SparkSession): CleanupAuditTableService =
        CleanupAuditTableService().also { service ->
            service.sparkSessionProvider = mockk<SparkSessionProvider>().also { every { it.getOrCreate() } returns spark }
            service.eventStreamAuditWriter = eventStreamWriter(spark)
            service.sleeper = {}
        }

    private fun List<CapturedLog>.fallbackWarnings() =
        filter { it.level == Logger.Level.WARN && it.message.contains("writes them to") && it.message.contains("with Spark SQL") }

    @Test
    fun `on the happy path rows go to the event stream and no SQL creates or alters the table`() {
        val service = service(spark())

        service.prepareAuditDestination()
        service.writeAuditRecord(sampleAuditRecord())
        service.writeAuditRecord(sampleAuditRecord(databaseName = "other"))

        assertEquals(listOf("[]"), eventStream.requests.take(1).map { it.body })
        assertEquals(3, eventStream.requests.size)
        assertTrue(sqlStatements.none { it.contains("CREATE", ignoreCase = true) || it.contains("ALTER", ignoreCase = true) }, sqlStatements.toString())
        assertTrue(sqlStatements.isEmpty(), sqlStatements.toString())
    }

    @Test
    fun `each unavailable answer falls back to creating the table if missing and inserting, and warns once`() {
        listOf(404, 403, 401).forEach { status ->
            sqlStatements.clear()
            eventStream.requests.clear()
            eventStream.answer(status)
            capturingLogs { logs ->
                val service = service(spark())

                service.writeAuditRecord(sampleAuditRecord())
                service.writeAuditRecord(sampleAuditRecord(databaseName = "other"))

                assertEquals(1, logs.fallbackWarnings().size, "HTTP $status")
            }
            // The event stream is asked once; the run then stays on Spark SQL.
            assertEquals(1, eventStream.requests.size, "HTTP $status")
            assertEquals(1, sqlStatements.count { it.startsWith("CREATE TABLE IF NOT EXISTS ${CleanupAuditTableService.AUDIT_TABLE_NAME}") }, "HTTP $status")
            assertEquals(2, sqlStatements.count { it.startsWith("INSERT INTO ${CleanupAuditTableService.AUDIT_TABLE_NAME}") }, "HTTP $status")
        }
    }

    @Test
    fun `a connection error falls back to Spark SQL`() {
        val url = eventStream.internalIngestUrl
        eventStream.close()
        capturingLogs { logs ->
            service(spark(ingestUrl = url)).writeAuditRecord(sampleAuditRecord())

            assertEquals(1, logs.fallbackWarnings().size)
        }

        assertTrue(sqlStatements.first().startsWith("CREATE TABLE IF NOT EXISTS"))
        assertTrue(sqlStatements.last().startsWith("INSERT INTO"))
    }

    @Test
    fun `no configured event stream falls back to Spark SQL`() {
        service(spark(ingestUrl = null)).writeAuditRecord(sampleAuditRecord())

        assertTrue(eventStream.requests.isEmpty())
        assertTrue(sqlStatements.last().startsWith("INSERT INTO"))
    }

    @Test
    fun `the fallback adds columns an older table lacks, as before`() {
        eventStream.answer(404)
        val columns = CleanupAuditTableService.AUDIT_TABLE_COLUMNS.map { it.first } - "prev_run_id"

        service(spark(tableColumns = columns)).writeAuditRecord(sampleAuditRecord())

        assertTrue(sqlStatements.contains("ALTER TABLE ${CleanupAuditTableService.AUDIT_TABLE_NAME} ADD COLUMN prev_run_id STRING"), sqlStatements.toString())
    }

    @Test
    fun `a refused row is not written another way`() {
        eventStream.answer(400)

        assertThrows(IllegalStateException::class.java) { service(spark()).writeAuditRecord(sampleAuditRecord()) }

        assertTrue(sqlStatements.isEmpty())
    }

    @Test
    fun `an intent row the event stream took is read again until it shows`() {
        val spark = spark(intentCounts = listOf(0L, 0L, 1L))
        val service = service(spark)
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))

        assertTrue(service.intentRecorded("run-1", "job-1", "spark_catalog", "sales"))

        verify(exactly = 3) { spark.catalog().refreshTable(CleanupAuditTableService.AUDIT_TABLE_NAME) }
    }

    @Test
    fun `an intent row that does not show within the wait is not recorded`() {
        val spark = spark(intentCounts = listOf(0L))
        val service = service(spark)
        var now = 0L
        service.nanoTime = { now }
        service.sleeper = { now += it.toNanos() }
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))

        assertFalse(service.intentRecorded("run-1", "job-1", "spark_catalog", "sales"))

        assertEquals(Duration.ofMinutes(5), Duration.ofNanos(now))
    }

    @Test
    fun `an intent row written with Spark SQL is read once`() {
        eventStream.answer(404)
        val spark = spark(intentCounts = listOf(0L, 1L))
        val service = service(spark)
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))

        assertFalse(service.intentRecorded("run-1", "job-1", "spark_catalog", "sales"))
    }

    @Test
    fun `an intent row the event stream refused is not waited for`() {
        val spark = spark(intentCounts = listOf(0L))
        val service = service(spark)
        var slept = Duration.ZERO
        service.sleeper = { slept += it }
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))
        eventStream.answer(400)
        assertThrows(IllegalStateException::class.java) { service.writeAuditRecord(sampleAuditRecord(databaseName = "other", status = AUDIT_STATUS_INTENT)) }

        assertFalse(service.intentRecorded("run-1", "job-1", "spark_catalog", "other"))

        assertEquals(Duration.ZERO, slept)
    }

    @Test
    fun `an intent row stored twice still reads as recorded`() {
        val service = service(spark(intentCounts = listOf(2L)))
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))

        assertTrue(service.intentRecorded("run-1", "job-1", "spark_catalog", "sales"))
    }

    @Test
    fun `only the intent row of the same run and database is waited for`() {
        val service = service(spark(intentCounts = listOf(0L)))
        var slept = Duration.ZERO
        service.sleeper = { slept += it }
        service.writeAuditRecord(sampleAuditRecord(status = AUDIT_STATUS_INTENT))
        service.writeAuditRecord(sampleAuditRecord(databaseName = "other"))

        assertFalse(service.intentRecorded("run-1", "job-1", "spark_catalog", "other"))
        assertEquals(Duration.ZERO, slept)
    }

    @Test
    fun `an unavailable event stream at the start prepares the table before any database is read`() {
        listOf(404, 403, 401).forEach { status ->
            sqlStatements.clear()
            eventStream.requests.clear()
            eventStream.answer(status)
            capturingLogs { logs ->
                val service = service(spark())

                service.prepareAuditDestination()
                assertTrue(sqlStatements.single().startsWith("CREATE TABLE IF NOT EXISTS"), "HTTP $status")

                service.writeAuditRecord(sampleAuditRecord())
                assertEquals(1, logs.fallbackWarnings().size, "HTTP $status")
            }
            assertEquals(listOf("[]"), eventStream.requests.map { it.body }, "HTTP $status")
            assertEquals(1, sqlStatements.count { it.startsWith("CREATE TABLE") }, "HTTP $status")
            assertEquals(1, sqlStatements.count { it.startsWith("INSERT INTO") }, "HTTP $status")
        }
    }

    @Test
    fun `a failure to prepare the table at the start stops the run`() {
        val spark = spark(ingestUrl = null)
        every { spark.sql(match { it.startsWith("CREATE TABLE") }) } throws IllegalStateException("denied")

        assertThrows(IllegalStateException::class.java) { service(spark).prepareAuditDestination() }
    }

    @Test
    fun `a refused check at the start keeps posting rows to the event stream`() {
        eventStream.answer(500)
        val service = service(spark())

        service.prepareAuditDestination()
        service.writeAuditRecord(sampleAuditRecord())

        assertEquals(2, eventStream.requests.size)
        assertTrue(sqlStatements.isEmpty())
    }
}
