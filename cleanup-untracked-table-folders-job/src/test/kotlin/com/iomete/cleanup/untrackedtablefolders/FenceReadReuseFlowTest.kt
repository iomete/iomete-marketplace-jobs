package com.iomete.cleanup.untrackedtablefolders

import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.putFolder
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredDatabase
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredTable
import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.storage.InMemoryS3FileSystem
import com.iomete.cleanup.untrackedtablefolders.storage.OTHER_STORAGE_REUSE_MAX_AGE
import io.mockk.every
import io.mockk.verify
import java.time.Duration
import org.apache.hadoop.fs.FileSystem
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

private const val R_CATALOG = "example_catalog"
private const val R_WAREHOUSE = "s3a://bucket/lake"
private const val R_SALES = "s3a://bucket/lake/sales.db"
private const val R_MARKETING = "s3a://bucket/lake/marketing.db"
private const val R_ARCHIVE = "s3a://bucket/lake/archive.db"

// The deletion fence reuses recent reads of other storage instead of reading the whole platform again for each
// database. This database's own tables are always read again, and old reads are not reused.
class FenceReadReuseFlowTest {
    private val clock = TestClock()

    @BeforeEach
    fun setUp() {
        InMemoryS3FileSystem.reset()
    }

    @AfterEach
    fun tearDown() {
        InMemoryS3FileSystem.reset()
        FileSystem.closeAll()
    }

    @Test
    fun `other storage is read once for the run, and each deleting database reads only its own tables again`() {
        folders(R_SALES, "t1", "orphan")
        folders(R_MARKETING, "m1", "orphan")
        val flow = flow(databases = listOf("sales", "marketing"))
        every { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "marketing") } returns
            DiscoveredDatabase(R_CATALOG, "marketing", R_MARKETING, listOf(table("marketing", "$R_MARKETING/m1")))

        flow.run()

        assertEquals(listOf(listOf("$R_SALES/orphan"), listOf("$R_MARKETING/orphan")), flow.auditRecords.map { it.deletedFolders })
        flow.auditRecords.forEach { assertTrue("final_recheck_before_deletion" in it.diagnosticDetails.getValue("ownership_checks")) }
        // With fresh fence reads this was 3, 3, 2 and 2.
        verify(exactly = 1) { flow.catalogDiscoveryService.visibleDatabaseLocations(R_CATALOG) }
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") }
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "marketing") }
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "sales") }
        // The first read of each database, then its own reread at the fence.
        verify(exactly = 2) { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "sales") }
        verify(exactly = 2) { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "marketing") }
    }

    // The accepted window: an owner that another database registers after a reused read is not seen by it.
    @Test
    fun `a table another database registers after a recent read is not seen until the next read of other storage`() {
        folders(R_SALES, "t1", "orders", "orphan")
        val flow = flow(databases = listOf("sales"))
        every { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") } returnsMany
            listOf(emptyList(), listOf(table("archive", "$R_SALES/orders")))
        advanceDuringInspection(OTHER_STORAGE_REUSE_MAX_AGE.minusMinutes(1))

        flow.run()

        assertEquals(listOf("$R_SALES/orders", "$R_SALES/orphan"), flow.auditRecords.single().deletedFolders)
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") }
    }

    @Test
    fun `reads older than the reuse limit are made again before deleting, and see a new owner`() {
        folders(R_SALES, "t1", "orders", "orphan")
        val flow = flow(databases = listOf("sales"))
        every { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") } returnsMany
            listOf(emptyList(), listOf(table("archive", "$R_SALES/orders")))
        advanceDuringInspection(OTHER_STORAGE_REUSE_MAX_AGE.plusMinutes(1))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$R_SALES/orphan"), record.deletedFolders)
        assertEquals("$R_SALES/orders", record.diagnosticDetails["folder_kept_at_final_check_paths_sample"])
        verify(exactly = 2) { flow.catalogDiscoveryService.visibleDatabaseLocations(R_CATALOG) }
        verify(exactly = 2) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") }
    }

    @Test
    fun `a fresh read made at one database's fence is reused by the next database`() {
        folders(R_SALES, "t1", "orphan")
        folders(R_MARKETING, "m1", "orphan")
        val flow = flow(databases = listOf("sales", "marketing"))
        every { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "marketing") } returns
            DiscoveredDatabase(R_CATALOG, "marketing", R_MARKETING, listOf(table("marketing", "$R_MARKETING/m1")))
        advanceDuringInspection(OTHER_STORAGE_REUSE_MAX_AGE.plusMinutes(1))

        flow.run()

        assertEquals(listOf(listOf("$R_SALES/orphan"), listOf("$R_MARKETING/orphan")), flow.auditRecords.map { it.deletedFolders })
        // The first read, and the fresh read at the fence of sales. Marketing reuses the second.
        verify(exactly = 2) { flow.catalogDiscoveryService.visibleDatabaseLocations(R_CATALOG) }
        verify(exactly = 2) { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") }
    }

    @Test
    fun `an owner in this database that appears after the first read is still seen, because its tables are read again`() {
        folders(R_SALES, "t1", "orders", "orphan")
        val flow = flow(databases = listOf("sales"))
        every { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "sales") } returnsMany
            listOf(
                DiscoveredDatabase(R_CATALOG, "sales", R_SALES, listOf(table("sales", "$R_SALES/t1"))),
                DiscoveredDatabase(R_CATALOG, "sales", R_SALES, listOf(table("sales", "$R_SALES/t1"), table("sales", "$R_SALES/orders"))),
            )

        flow.run()

        assertEquals(listOf("$R_SALES/orphan"), flow.auditRecords.single().deletedFolders)
        assertTrue(flow.objectExists("$R_SALES/orders/part-0.parquet"))
        verify(exactly = 1) { flow.catalogDiscoveryService.visibleDatabaseLocations(R_CATALOG) }
    }

    // The clock moves while the job lists the folders it inspects, after the first read and before deletion.
    private fun advanceDuringInspection(by: Duration) {
        var moved = false
        InMemoryS3FileSystem.afterListFiles = { root, _ ->
            if (!moved && root == "$R_SALES/orphan") {
                moved = true
                clock.advance(by)
            }
        }
    }

    private fun flow(databases: List<String>): CleanupFlowHarness {
        val flow =
            CleanupFlowHarness(
                ApplicationConfig(catalog = R_CATALOG, databases = databases, dryRun = false, deleteEnabled = true),
                ticker = clock,
                otherStorageReuseMaxAge = OTHER_STORAGE_REUSE_MAX_AGE,
            )
        every { flow.catalogDiscoveryService.discoverDatabase(R_CATALOG, "sales") } returns
            DiscoveredDatabase(R_CATALOG, "sales", R_SALES, listOf(table("sales", "$R_SALES/t1")))
        every { flow.catalogDiscoveryService.sharedWarehouseRoots(R_CATALOG) } returns listOf(R_WAREHOUSE)
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(R_CATALOG) } returns
            mapOf("sales" to R_SALES, "marketing" to R_MARKETING, "archive" to R_ARCHIVE)
        every { flow.catalogDiscoveryService.discoverTables(R_CATALOG, "archive") } returns emptyList()
        return flow
    }

    private fun folders(
        root: String,
        vararg children: String,
    ) {
        putFolder(root)
        children.forEach { putFolder("$root/$it", "part-0.parquet") }
    }

    private fun table(
        database: String,
        location: String,
    ): DiscoveredTable = DiscoveredTable(R_CATALOG, database, location.substringAfterLast('/'), isTemporary = false, location = location)
}
