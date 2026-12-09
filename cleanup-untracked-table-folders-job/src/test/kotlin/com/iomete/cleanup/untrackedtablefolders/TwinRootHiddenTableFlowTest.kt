package com.iomete.cleanup.untrackedtablefolders

import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.ENDPOINT
import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.putFolder
import com.iomete.cleanup.untrackedtablefolders.audit.AuditHistoryRow
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredDatabase
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredTable
import com.iomete.cleanup.untrackedtablefolders.catalog.RestNamespaceRoot
import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.storage.InMemoryS3FileSystem
import io.mockk.every
import org.apache.hadoop.fs.FileSystem
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

private const val CATALOG = "example_catalog"
private const val WAREHOUSE = "s3a://bucket/lake"
private const val DB_FOLDER = "s3a://bucket/lake/a.db"
private const val TWIN = "s3a://bucket/lake/a"
private const val HIDDEN = "$TWIN/hidden-0a1b2c"
private const val JOB = "job-1"

// The folder without .db is a cleanup root by the catalog's settings, also with no visible table in it. A live table
// the job cannot see there looks like a dropped one, so its folders are held unless the operator states that no catalog
// outside the session stores tables there. With that statement it goes through confirmation like any orphan.
class TwinRootHiddenTableFlowTest {
    @BeforeEach
    fun setUp() {
        InMemoryS3FileSystem.reset()
        putFolder(DB_FOLDER)
        putFolder("$DB_FOLDER/orders", "part-00000-a.parquet")
        putFolder(TWIN)
        putFolder(HIDDEN, "data/part-00000-a.parquet")
        InMemoryS3FileSystem.putFileWithContent(
            ENDPOINT,
            "$HIDDEN/metadata/v1.metadata.json",
            """{"format-version":2,"table-uuid":"u9","location":"$HIDDEN"}""".toByteArray(),
        )
    }

    @AfterEach
    fun tearDown() {
        InMemoryS3FileSystem.reset()
        FileSystem.closeAll()
    }

    @Test
    fun `a table the job cannot see in the folder without db is held, also after confirmation`() {
        val (first, second) = confirmedRuns(cleanRootsWithoutVisibleTables = false)

        assertEquals("used", first.auditRecords.single().diagnosticDetails["managed_root_status"])
        assertEquals("root_without_visible_table=1", second.auditRecords.single().diagnosticDetails["held_folder_counts"])
        assertEquals(emptyList<String>(), second.auditRecords.single().deletedFolders)
        assertTrue(second.objectExists("$HIDDEN/metadata/v1.metadata.json"))
    }

    @Test
    fun `with the operator's statement a table the job cannot see in the folder without db goes through confirmation like any orphan`() {
        val (first, second) = confirmedRuns(cleanRootsWithoutVisibleTables = true)

        assertEquals("used", first.auditRecords.single().diagnosticDetails["managed_root_status"])
        assertEquals(listOf(HIDDEN), second.auditRecords.single().deletedFolders)
        assertFalse(second.objectExists("$HIDDEN/metadata/v1.metadata.json"))
    }

    private fun confirmedRuns(cleanRootsWithoutVisibleTables: Boolean): Pair<CleanupFlowHarness, CleanupFlowHarness> {
        val first = flow(dryRun = true, history = emptyList(), cleanRootsWithoutVisibleTables).also { it.run() }
        val row = first.auditRecords.single()
        val confirmed =
            AuditHistoryRow(
                row.runId,
                row.status,
                Instant.now().minus(Duration.ofHours(73)),
                row.candidateFolders,
                row.deletedFolders,
                row.candidateFingerprints,
                row.prevRunId,
            )
        val second = flow(dryRun = false, history = listOf(confirmed), cleanRootsWithoutVisibleTables).also { it.run() }
        return first to second
    }

    private fun flow(
        dryRun: Boolean,
        history: List<AuditHistoryRow>,
        cleanRootsWithoutVisibleTables: Boolean,
    ): CleanupFlowHarness {
        val flow =
            CleanupFlowHarness(
                ApplicationConfig(
                    catalog = CATALOG,
                    databases = listOf("a"),
                    dryRun = dryRun,
                    deleteEnabled = !dryRun,
                    cleanRootsWithoutVisibleTables = cleanRootsWithoutVisibleTables,
                ),
                realStorageHolds = true,
            )
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "a") } returns
            DiscoveredDatabase(
                CATALOG,
                "a",
                DB_FOLDER,
                listOf(DiscoveredTable(CATALOG, "a", "orders", isTemporary = false, location = "$DB_FOLDER/orders")),
            )
        every { flow.catalogDiscoveryService.restNamespaceRoot(CATALOG, "a") } returns RestNamespaceRoot(TWIN, "derived")
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns emptyMap()
        every { flow.catalogDiscoveryService.sharedWarehouseRoots(CATALOG) } returns listOf(WAREHOUSE)
        every { flow.auditTableService.currentExternalJobId() } returns JOB
        every { flow.auditTableService.readHistory(JOB, CATALOG, "a", any()) } returns history
        return flow
    }
}
