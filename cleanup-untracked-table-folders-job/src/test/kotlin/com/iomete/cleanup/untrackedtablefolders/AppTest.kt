package com.iomete.cleanup.untrackedtablefolders

import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.putFolder
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredDatabase
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredTable
import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.logging.capturingLogs
import com.iomete.cleanup.untrackedtablefolders.service.AuditIntegrityLostException
import com.iomete.cleanup.untrackedtablefolders.service.CleanupUntrackedTableFoldersService
import com.iomete.cleanup.untrackedtablefolders.storage.InMemoryS3FileSystem
import io.mockk.Called
import io.mockk.Runs
import io.mockk.every
import io.mockk.just
import io.mockk.mockk
import io.mockk.verify
import org.apache.hadoop.fs.FileSystem
import org.jboss.logging.Logger
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.IOException

private const val CATALOG = "example_catalog"
private const val WAREHOUSE = "s3a://bucket/lake"
private const val DATABASE_A = "$WAREHOUSE/a.db"

class AppTest {
    private val service: CleanupUntrackedTableFoldersService = mockk()

    @Test
    fun `a finished run exits with 0`() {
        every { service.run() } just Runs

        capturingLogs { logs ->
            assertEquals(0, app().run())
            assertTrue(logs.none { it.level == Logger.Level.ERROR })
        }
    }

    @Test
    fun `a failed run exits with 1 and logs a sanitized summary instead of the exception`() {
        every { service.run() } throws
            IllegalStateException(
                "Audit table write failed\u001B[2J: password=CANARY_APP_PASSWORD",
                IOException("Connection refused: token=CANARY_APP_TOKEN"),
            )

        capturingLogs { logs ->
            assertEquals(1, app().run())

            val error = logs.single { it.level == Logger.Level.ERROR }
            assertEquals(
                "Cleanup untracked table folders job failed (java.lang.IllegalStateException: Audit table write failed\\u001B[2J: " +
                    "password=***; caused by java.io.IOException: Connection refused: token=***)",
                error.message,
            )
            assertTrue(logs.all { it.thrown == null })
            assertTrue(logs.none { "CANARY" in it.message || '\u001B' in it.message })
            assertFalse(logs.any { it.message == "Cleanup untracked table folders job finished" })
        }
    }

    @Test
    fun `an Error exits with 1 as well`() {
        every { service.run() } throws StackOverflowError("deep recursion")

        capturingLogs { logs ->
            assertEquals(1, app().run())
            assertEquals(
                "Cleanup untracked table folders job failed (java.lang.StackOverflowError: deep recursion)",
                logs.single { it.level == Logger.Level.ERROR }.message,
            )
        }
    }

    // This release reports only. A configuration that asks for deletion stops before the cleanup service is used.
    @ParameterizedTest(name = "dry_run={0}, delete_enabled={1} is refused")
    @CsvSource("false, true", "true, true", "false, false")
    fun `a configuration that asks for deletion is refused before the cleanup starts`(
        dryRun: Boolean,
        deleteEnabled: Boolean,
    ) {
        capturingLogs { logs ->
            assertEquals(1, app(ApplicationConfig(catalog = CATALOG, databases = listOf("a"), dryRun = dryRun, deleteEnabled = deleteEnabled)).run())

            assertEquals(
                "Deletion mode is not available in this release. The run stopped before reading any catalog or storage, " +
                    "and nothing was deleted. Set dry_run=true and delete_enabled=false. " +
                    "Configured: dry_run=$dryRun, delete_enabled=$deleteEnabled.",
                logs.single { it.level == Logger.Level.ERROR }.message,
            )
            assertFalse(logs.any { it.message == "Cleanup untracked table folders job finished" })
        }
        verify { service wasNot Called }
    }

    @Test
    fun `a refused deletion run reads no catalog or storage, writes no audit row and deletes nothing`() {
        val config = ApplicationConfig(catalog = CATALOG, databases = listOf("a"), dryRun = false, deleteEnabled = true)
        val flow = flowWithDatabaseA(config)

        assertEquals(1, App().also { it.config = config; it.cleanupService = flow.service }.run())

        verify { flow.catalogDiscoveryService wasNot Called }
        verify { flow.auditTableService wasNot Called }
        assertTrue(flow.auditRecords.isEmpty() && flow.intentRecords.isEmpty() && flow.summaries.isEmpty())
        assertTrue(flow.objectExists("$DATABASE_A/orphan/part-0.parquet"))
        assertTrue(flow.objectExists("$DATABASE_A/orders/part-0.parquet"))
    }

    @Test
    fun `a dry run with an orphan folder still runs, reports it and deletes nothing`() {
        val config = ApplicationConfig(catalog = CATALOG, databases = listOf("a"))
        val flow = flowWithDatabaseA(config)

        capturingLogs { logs ->
            assertEquals(0, App().also { it.config = config; it.cleanupService = flow.service }.run())
            assertTrue(logs.none { it.level == Logger.Level.ERROR })
        }

        assertEquals(listOf("a" to "SUCCESS"), flow.auditRecords.map { it.databaseName to it.status })
        assertTrue(flow.summaryLines().any { "$DATABASE_A/orphan" in it })
        assertTrue(flow.objectExists("$DATABASE_A/orphan/part-0.parquet"))
    }

    // FAILED rows are the per-database result; only a failure of the job itself changes the exit code.
    @Test
    fun `a dry run whose every database row is FAILED still exits with 0`() {
        val config = ApplicationConfig(catalog = CATALOG, databases = listOf("a", "b"))
        val flow = flowWithDatabaseA(config)
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "a") } throws IllegalStateException("catalog unavailable")
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "b") } throws IllegalStateException("catalog unavailable")

        capturingLogs { logs ->
            assertEquals(0, App().also { it.config = config; it.cleanupService = flow.service }.run())

            assertEquals(
                listOf(Triple("a", "FAILED", "unexpected_error"), Triple("b", "FAILED", "unexpected_error")),
                flow.auditRecords.map { Triple(it.databaseName, it.status, it.statusReason) },
            )
            assertTrue(logs.any { it.message == "Cleanup untracked table folders job finished" })
            assertFalse(logs.any { it.message.startsWith("Cleanup untracked table folders job failed") })
        }
    }

    @Test
    fun `a dry run whose audit write fails exits with 1`() {
        val config = ApplicationConfig(catalog = CATALOG, databases = listOf("a"))
        val flow = flowWithDatabaseA(config)
        every { flow.service.cleanupAuditTableService.writeAuditRecord(any()) } throws IllegalStateException("audit table unavailable")

        capturingLogs { logs ->
            assertEquals(1, App().also { it.config = config; it.cleanupService = flow.service }.run())

            assertTrue(
                logs.single { it.level == Logger.Level.ERROR && it.message.startsWith("Cleanup untracked table folders job failed") }
                    .message.contains(AuditIntegrityLostException::class.java.name),
            )
            assertFalse(logs.any { it.message == "Cleanup untracked table folders job finished" })
        }
    }

    @AfterEach
    fun tearDown() {
        InMemoryS3FileSystem.reset()
        FileSystem.closeAll()
    }

    private fun flowWithDatabaseA(config: ApplicationConfig): CleanupFlowHarness {
        InMemoryS3FileSystem.reset()
        putFolder(DATABASE_A)
        putFolder("$DATABASE_A/orders", "part-0.parquet")
        putFolder("$DATABASE_A/orphan", "part-0.parquet")
        val flow = CleanupFlowHarness(config)
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "a") } returns
            DiscoveredDatabase(
                CATALOG,
                "a",
                DATABASE_A,
                listOf(DiscoveredTable(CATALOG, "a", "orders", isTemporary = false, location = "$DATABASE_A/orders")),
            )
        every { flow.catalogDiscoveryService.sharedWarehouseRoots(CATALOG) } returns listOf(WAREHOUSE)
        return flow
    }

    private fun app(config: ApplicationConfig = ApplicationConfig(catalog = CATALOG, databases = listOf("a"))): App =
        App().also {
            it.config = config
            it.cleanupService = service
        }
}
