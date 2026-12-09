package com.iomete.cleanup.untrackedtablefolders

import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.ENDPOINT
import com.iomete.cleanup.untrackedtablefolders.CleanupFlowHarness.Companion.putFolder
import com.iomete.cleanup.untrackedtablefolders.audit.CleanupAuditRecord
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredDatabase
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredTable
import com.iomete.cleanup.untrackedtablefolders.catalog.NO_DATABASE_FOLDER
import com.iomete.cleanup.untrackedtablefolders.catalog.RestNamespaceRoot
import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.storage.InMemoryS3FileSystem
import io.mockk.every
import io.mockk.verify
import org.apache.hadoop.fs.FileSystem
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

private const val CATALOG = "example_catalog"
private const val WAREHOUSE = "s3a://bucket/lake"
private const val DB_FOLDER = "s3a://bucket/lake/sales.db"
private const val REST_FOLDER = "s3a://bucket/lake/sales"

// A database whose tables sit in both <warehouse>/sales.db and <warehouse>/sales, where the catalog derives
// <warehouse>/sales for this database. Both folders are cleanup roots.
class AutomaticMultiRootFlowTest {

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
    fun `orphans in both folders are deleted and every table folder survives`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertNull(record.statusReason)
        assertEquals(DB_FOLDER, record.storageScanLocation)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.candidateFolders)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertEquals(4, record.storageFolderCount)
        assertTrue(flow.objectExists("$DB_FOLDER/t_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/t_rest/part-0.parquet"))
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
        assertEquals("$DB_FOLDER=2\n$REST_FOLDER=2", record.diagnosticDetails["cleanup_root_folder_counts"])
        assertEquals("complete", record.diagnosticDetails["scan_plan_coverage"])
        assertEquals("0", record.diagnosticDetails["report_only_folder_count"])
        // Each folder is one root, listed once.
        assertEquals("2", record.diagnosticDetails["scan_root_count"])
        assertEquals(
            listOf("$DB_FOLDER=cleanup:scanned:visible_tables=1", "$REST_FOLDER=cleanup:scanned:visible_tables=1"),
            rootLines(record).sorted(),
        )
        val summary = flow.summaryLines()
        assertTrue("  Folders scanned under                            $DB_FOLDER" in summary)
        assertTrue("                                                   $REST_FOLDER" in summary)
        assertTrue("  Folders are deleted only under the cleanup roots. Other roots are listed for review only." in summary)
    }

    @Test
    fun `a dry run lists orphans in both folders and deletes nothing`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), dryRun = true)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.candidateFolders)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
    }

    @Test
    fun `tables only in the folder without db plus one external table clean that folder instead of blocking`() {
        folders(REST_FOLDER, "t1", "t2", "orphan")
        folders("s3a://bucket2/ext", "t_ext", "orphan_ext")
        val flow = flow(tables = listOf("$REST_FOLDER/t1", "$REST_FOLDER/t2", "s3a://bucket2/ext/t_ext"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals("partial_scan_coverage", record.statusReason)
        assertEquals(REST_FOLDER, record.storageScanLocation)
        assertEquals(listOf("$REST_FOLDER/orphan"), record.deletedFolders)
        assertTrue(flow.objectExists("s3a://bucket2/ext/orphan_ext/part-0.parquet"))
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
        // The .db folder is a cleanup root too. Here it does not exist, so it is listed as absent.
        assertTrue("$DB_FOLDER=cleanup:absent:visible_tables=0" in rootLines(record), rootLines(record).toString())
    }

    @Test
    fun `tables only in the folder without db plus one external table clean that folder and hold the db folder`() {
        folders(REST_FOLDER, "t1", "orphan")
        folders(DB_FOLDER, "orphan_db")
        val flow = flow(tables = listOf("$REST_FOLDER/t1", "s3a://bucket2/ext/t_ext"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS" to "partial_scan_coverage", record.status to record.statusReason)
        assertEquals(listOf("$REST_FOLDER/orphan"), record.deletedFolders)
        assertEquals("root_without_visible_table=1", record.diagnosticDetails["held_folder_counts"])
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_db/part-0.parquet"))
    }

    @Test
    fun `tables only in the folder without db plus one external table also clean the db folder when the operator opts in`() {
        folders(REST_FOLDER, "t1", "orphan")
        folders(DB_FOLDER, "orphan_db")
        val flow = flow(tables = listOf("$REST_FOLDER/t1", "s3a://bucket2/ext/t_ext"), cleanRootsWithoutVisibleTables = true)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS" to "partial_scan_coverage", record.status to record.statusReason)
        assertEquals(listOf("$DB_FOLDER/orphan_db", "$REST_FOLDER/orphan"), record.deletedFolders.sorted())
        assertTrue(flow.objectExists("$REST_FOLDER/t1/part-0.parquet"))
    }

    @Test
    fun `when the folder without db cannot be listed, the db folder alone with no table blocks`() {
        folders(REST_FOLDER, "t1", "orphan")
        folders(DB_FOLDER, "orphan_db")
        InMemoryS3FileSystem.failListFor = REST_FOLDER
        val flow = flow(tables = listOf("$REST_FOLDER/t1", "$REST_FOLDER/t2"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED" to "cleanup_root_has_no_visible_table", record.status to record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_db/part-0.parquet"))
    }

    @Test
    fun `a folder without db that does not exist leaves the db folder cleaned`() {
        folders(DB_FOLDER, "t1", "orphan")
        val flow = flow(tables = listOf("$DB_FOLDER/t1", "s3a://bucket2/ext/t_ext"))

        flow.run()

        val record = flow.auditRecords.single()
        // The external table is outside both folders, so coverage is partial, as before.
        assertEquals("SUCCESS" to "partial_scan_coverage", record.status to record.statusReason)
        assertEquals(listOf("$DB_FOLDER/orphan"), record.deletedFolders)
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
    }

    // Dropped tables and a table the job cannot see look the same there, so the folders wait for the operator.
    @Test
    fun `the folders of the folder without db are held when every table stored there was dropped`() {
        folders(DB_FOLDER, "t1", "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t1", "s3a://bucket2/ext/t_ext"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan"), record.deletedFolders)
        assertEquals("root_without_visible_table=1", record.diagnosticDetails["held_folder_counts"])
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `the folder without db is cleaned when every table stored there was dropped and the operator opts in`() {
        folders(DB_FOLDER, "t1", "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t1", "s3a://bucket2/ext/t_ext"), cleanRootsWithoutVisibleTables = true)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
        assertTrue(flow.objectExists("$DB_FOLDER/t1/part-0.parquet"))
    }

    @Test
    fun `tables only outside both folders never make the folder without db a cleanup root`() {
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("s3a://bucket2/ext/t_ext"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SKIPPED" to "scan_root_outside_database_boundary", record.status to record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a database with no visible table is skipped even though the catalog derives its folder without db`() {
        folders(DB_FOLDER, "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = emptyList())

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SKIPPED" to "no_active_tables_in_database", record.status to record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a folder that does not exist leaves the other folder cleaned`() {
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        // The table in the .db folder has no objects yet, so that folder does not exist.
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertTrue("$DB_FOLDER=cleanup:absent:visible_tables=1" in rootLines(record))
        assertEquals("$REST_FOLDER=2", record.diagnosticDetails["cleanup_root_folder_counts"])
    }

    @Test
    fun `an empty folder is scanned with no folders and the other folder is cleaned`() {
        putFolder(DB_FOLDER)
        putFolder("$DB_FOLDER/t_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue("- $DB_FOLDER  cleanup  scanned  visible tables at any depth: 1" in flow.summaryLines())
    }

    @Test
    fun `folders are found and deleted without directory marker objects`() {
        InMemoryS3FileSystem.impliedDirectories = true
        listOf("$DB_FOLDER/t_hive", "$DB_FOLDER/orphan_hive", "$REST_FOLDER/t_rest", "$REST_FOLDER/orphan_rest").forEach {
            InMemoryS3FileSystem.putFile(ENDPOINT, "$it/part-0.parquet", length = 1)
        }
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue(flow.objectExists("$DB_FOLDER/t_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/t_rest/part-0.parquet"))
        assertFalse(InMemoryS3FileSystem.paths(ENDPOINT).any { it == DB_FOLDER || it == REST_FOLDER })
    }

    @Test
    fun `a listing failure in the folder without db leaves only the db folder cleaned`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        InMemoryS3FileSystem.failListFor = REST_FOLDER
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals("partial_scan_coverage", record.statusReason)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals(DB_FOLDER, record.diagnosticDetails["cleanup_roots"])
        assertEquals("refused:listing_failed", record.diagnosticDetails["managed_root_status"])
        assertTrue("$REST_FOLDER=cleanup:listing_failed:visible_tables=1" in rootLines(record))
        assertEquals("partial", record.diagnosticDetails["scan_plan_coverage"])
    }

    @Test
    fun `a listing failure in the db folder leaves only the other folder cleaned`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        InMemoryS3FileSystem.failListFor = DB_FOLDER
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("partial_scan_coverage", record.statusReason)
        assertEquals(REST_FOLDER, record.storageScanLocation)
        assertEquals(listOf("$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
        assertTrue("$DB_FOLDER=cleanup:listing_failed:visible_tables=1" in rootLines(record))
    }

    @Test
    fun `a listing failure in both folders fails the database and deletes nothing`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        InMemoryS3FileSystem.listFailures[DB_FOLDER] = java.io.IOException("denied")
        InMemoryS3FileSystem.listFailures[REST_FOLDER] = java.io.IOException("denied")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("FAILED", record.status)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `an unresolved table blocks deletion in both folders`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), unresolved = listOf(unresolved("broken")))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("unresolved_catalog_ownership", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
    }

    @Test
    fun `an unresolved table in the folder without db blocks the whole database`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "broken", "orphan_rest")
        val flow =
            flow(
                tables = listOf("$DB_FOLDER/t_hive", "s3a://bucket2/ext/t_ext"),
                unresolved = listOf(unresolved("broken", knownLocation = "$REST_FOLDER/broken")),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertTrue(record.deletedFolders.isEmpty())
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
    }

    @Test
    fun `unknown storage of other databases blocks deletion in both folders`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } throws IllegalStateException("listing denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
    }

    @Test
    fun `another database stored inside the folder without db survives`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest", "x_data")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns
            mapOf("sales" to DB_FOLDER, "x" to "$REST_FOLDER/x_data")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/x_data/part-0.parquet"))
    }

    @Test
    fun `another database stored inside the db folder is never a candidate`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive", "x_data")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), dryRun = true)
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns
            mapOf("sales" to DB_FOLDER, "x" to "$DB_FOLDER/x_data")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.candidateFolders)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/x_data/part-0.parquet"))
    }

    @Test
    fun `the candidate limit counts folders from both roots`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), maxCandidateFolders = 1)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SKIPPED", record.status)
        assertEquals("too_many_candidate_folders", record.statusReason)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.candidateFolders)
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
    }

    @Test
    fun `exclude_database_folders protects the folder under both roots`() {
        folders(DB_FOLDER, "t_hive", "keep", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "keep", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), excludeDatabaseFolders = listOf("sales.keep"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue(flow.objectExists("$DB_FOLDER/keep/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/keep/part-0.parquet"))
        assertTrue("$DB_FOLDER/keep" in record.excludedPaths)
        assertTrue("$REST_FOLDER/keep" in record.excludedPaths)
    }

    @Test
    fun `a table that appears in the folder without db before deletion protects its folder`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "late_table")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "sales") } returnsMany
            listOf(
                database(listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest")),
                database(listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest", "$REST_FOLDER/late_table")),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/late_table"), record.candidateFolders)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/late_table/part-0.parquet"))
    }

    @Test
    fun `a failed delete in the second root keeps the deletions already made`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        InMemoryS3FileSystem.failDeleteFor = "$REST_FOLDER/orphan_rest/part-0.parquet"
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("FAILED", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertEquals("$REST_FOLDER/orphan_rest", record.diagnosticDetails["deletion_failed_folder_path"])
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
    }

    @Test
    fun `a REST root that is not derived keeps the folder without db report-only`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), restNamespaceRoot = RestNamespaceRoot(null, "unrecognized_uri"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertEquals("refused:rest_root_not_derived", record.diagnosticDetails["managed_root_status"])
        assertEquals(listOf("$REST_FOLDER/orphan_rest"), reportOnlyFolders(record))
    }

    @Test
    fun `a derived REST root elsewhere keeps the folder without db report-only`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow =
            flow(
                tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"),
                restNamespaceRoot = RestNamespaceRoot("s3a://bucket/other_lake/sales", "derived"),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertEquals("refused:rest_root_differs", record.diagnosticDetails["managed_root_status"])
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a database with every table in the db folder holds the folders of its folder without db`() {
        folders(DB_FOLDER, "t1", "t2", "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t1", "$DB_FOLDER/t2"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan"), record.deletedFolders)
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertEquals("root_without_visible_table=1", record.diagnosticDetails["held_folder_counts"])
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a database with every table in the db folder also cleans its folder without db when the operator opts in`() {
        folders(DB_FOLDER, "t1", "t2", "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t1", "$DB_FOLDER/t2"), cleanRootsWithoutVisibleTables = true)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
        assertEquals("used", record.diagnosticDetails["managed_root_status"])
        assertTrue(flow.objectExists("$DB_FOLDER/t1/part-0.parquet"))
    }

    @Test
    fun `a database with no derived REST folder keeps one cleanup root`() {
        folders(DB_FOLDER, "t1", "orphan")
        folders(REST_FOLDER, "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t1"), restNamespaceRoot = null)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan"), record.deletedFolders)
        assertEquals(DB_FOLDER, record.diagnosticDetails["cleanup_roots"])
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `another database stored at the folder without db protects every folder in it`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns
            mapOf("sales" to DB_FOLDER, "sales_copy" to REST_FOLDER)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertEquals("$DB_FOLDER\n$REST_FOLDER", record.diagnosticDetails["cleanup_roots"])
    }

    @Test
    fun `a table of a database at the warehouse that sits at the folder without db protects that folder`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns mapOf("sales" to DB_FOLDER, "default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists(CATALOG, "default", "sales") } returns REST_FOLDER

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a failed other-database lookup under one root blocks both roots`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns mapOf("sales" to DB_FOLDER, "default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists(CATALOG, "default", "sales") } throws IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertTrue("default_folders_of_other_databases" in notChecked(record))
    }

    @Test
    fun `an unresolved table still blocks the db folder when the folder without db cannot be listed`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "broken")
        InMemoryS3FileSystem.failListFor = REST_FOLDER
        val flow =
            flow(
                tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"),
                unresolved = listOf(unresolved("broken", knownLocation = "$REST_FOLDER/broken")),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("unresolved_catalog_ownership", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertEquals(DB_FOLDER, record.diagnosticDetails["cleanup_roots"])
        assertEquals("refused:listing_failed", record.diagnosticDetails["managed_root_status"])
    }

    @Test
    fun `a write path in the db folder of a table in the unlisted folder is protected`() {
        folders(DB_FOLDER, "t_hive", "rest_writes", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        InMemoryS3FileSystem.failListFor = REST_FOLDER
        val flow = flow(tables = emptyList())
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "sales") } returns
            DiscoveredDatabase(
                CATALOG,
                "sales",
                DB_FOLDER,
                listOf(table("t_hive", "$DB_FOLDER/t_hive"), table("t_rest", "$REST_FOLDER/t_rest", "$DB_FOLDER/rest_writes/data")),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.candidateFolders)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$DB_FOLDER/rest_writes/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `an external table's write path inside the cleanup root is protected`() {
        folders(REST_FOLDER, "t1", "ext_writes", "orphan")
        val flow = flow(tables = emptyList())
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "sales") } returns
            DiscoveredDatabase(
                CATALOG,
                "sales",
                DB_FOLDER,
                listOf(table("t1", "$REST_FOLDER/t1"), table("t_ext", "s3a://bucket2/ext/t_ext", "$REST_FOLDER/ext_writes/data")),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals("partial_scan_coverage", record.statusReason)
        assertEquals(listOf("$REST_FOLDER/orphan"), record.candidateFolders)
        assertEquals(listOf("$REST_FOLDER/orphan"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/ext_writes/part-0.parquet"))
    }

    @Test
    fun `partial coverage with an unresolved table blocks deletion`() {
        folders(REST_FOLDER, "t1", "orphan")
        val flow = flow(tables = listOf("$REST_FOLDER/t1", "s3a://bucket2/ext/t_ext"), unresolved = listOf(unresolved("broken")))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("unresolved_catalog_ownership", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$REST_FOLDER/orphan/part-0.parquet"))
    }

    @Test
    fun `counts and root fields cover only the roots that were listed`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest", "orphan_rest_2")
        InMemoryS3FileSystem.failListFor = REST_FOLDER
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals(2, record.storageFolderCount)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.candidateFolders)
        assertEquals(record.candidateFolders, record.deletedFolders)
        assertEquals(DB_FOLDER, record.diagnosticDetails["cleanup_roots"])
        assertEquals("$DB_FOLDER=2", record.diagnosticDetails["cleanup_root_folder_counts"])
    }

    // Another catalog on the same warehouse keeps its own sales database at <warehouse>/sales.
    @Test
    fun `another catalog's database at the folder without db protects every folder in it while the db folder is cleaned`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "views_t", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("sales" to REST_FOLDER)

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/views_t/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
    }

    @Test
    fun `a table that a catalog with no warehouse setting keeps in the folder without db survives`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "remote_t", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to emptyList())
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } returns mapOf("reports" to "s3a://bucket/remote/reports")
        every { flow.catalogDiscoveryService.discoverTables("remote", "reports") } returns
            listOf(DiscoveredTable("remote", "reports", "remote_t", false, location = "$REST_FOLDER/remote_t"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertTrue(flow.objectExists("$REST_FOLDER/remote_t/part-0.parquet"))
        assertTrue("visible_storage_of_other_session_catalogs" in checks(record))
        assertTrue("final_recheck_before_deletion" in checks(record))
    }

    // A database at the warehouse could hold a table on the path of either root. Only the lookup for the folder
    // without .db fails.
    @Test
    fun `another catalog's storage that cannot be read under the folder without db blocks both roots`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales") } throws IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        verify(exactly = 1) { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales.db") }
        assertFalse("visible_storage_of_other_session_catalogs" in checks(record))
        assertTrue("other_session_catalogs" in notChecked(record))
        assertTrue("final_recheck_before_deletion" in notChecked(record))
    }

    @Test
    fun `another catalog's storage that cannot be read under the folder without db at the final check blocks both roots`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales") } returns null andThenThrows
            IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        assertTrue("visible_storage_of_other_session_catalogs" in checks(record))
        assertFalse("final_recheck_before_deletion" in checks(record))
        assertTrue("final_recheck_before_deletion" in notChecked(record))
    }

    // The run keeps only database lists where every location was read. A namespace with no location of its own used to
    // count as unread, so every configured database read the whole list again (210 s each on a dev cluster).
    @Test
    fun `a catalog with a namespace that has no folder of its own is read once for every configured database`() {
        folders(DB_FOLDER, "t1", "orphan")
        folders("$WAREHOUSE/archive.db", "t2", "orphan")
        val flow = flow(tables = listOf("$DB_FOLDER/t1"), restNamespaceRoot = null, databases = listOf("sales", "archive"), dryRun = true)
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "archive") } returns
            DiscoveredDatabase(CATALOG, "archive", "$WAREHOUSE/archive.db", listOf(DiscoveredTable(CATALOG, "archive", "t2", false, location = "$WAREHOUSE/archive.db/t2")))
        every { flow.catalogDiscoveryService.restNamespaceRoot(CATALOG, "archive") } returns null
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to emptyList())
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } returns mapOf("default" to NO_DATABASE_FOLDER)
        every { flow.catalogDiscoveryService.discoverTables("remote", "default") } returns emptyList()

        flow.run()

        assertEquals(listOf("SUCCESS", "SUCCESS"), flow.auditRecords.map { it.status })
        assertEquals(listOf(listOf("$DB_FOLDER/orphan"), listOf("$WAREHOUSE/archive.db/orphan")), flow.auditRecords.map { it.candidateFolders })
        verify(exactly = 1) { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") }
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables("remote", "default") }
    }

    // A catalog whose server cannot be reached can take minutes to fail. The read fails under the folder with .db, so
    // the folder without .db is not read and the catalog is tried once.
    @Test
    fun `a catalog that cannot be reached is tried once for both folders, blocks both and is named on the row`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to emptyList())
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } throws
            IllegalStateException("catalog init failed", java.net.ConnectException("Connection timed out"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        verify(exactly = 1) { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") }
        val unreadable = "catalog=remote: the database list could not be read (ConnectException)"
        assertEquals(unreadable, record.diagnosticDetails["ownership_unreadable_sample"])
        assertTrue("other_session_catalogs" in notChecked(record))
        val summary = flow.summaryLines()
        assertTrue("  Unreadable   $unreadable" in summary)
        assertTrue("  OWNERSHIP CHECKS names what could not be read. The WARN log has the details." in summary)
    }

    // Reading the database list of this catalog took 257 s on a dev cluster, and was thrown away when a small catalog
    // of the session then failed its probe.
    @Test
    fun `a catalog of the session that can't show its tables are complete blocks deletion before this catalog's databases are read`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to listOf("remote"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } returns mapOf("default" to NO_DATABASE_FOLDER)
        every { flow.catalogDiscoveryService.missingNamespaceGaps("remote") } returns "missing_namespace_listed_views (unverified)"
        // Every table read of the catalog carries the probe's gaps, as IcebergCatalogReader does.
        every { flow.catalogDiscoveryService.discoverTables("remote", "default") } throws
            IllegalStateException("catalog=remote, database=default could not be read: missing_namespace_listed_views (unverified)")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        verify(exactly = 0) { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) }
        verify(exactly = 0) { flow.catalogDiscoveryService.discoverTables(any(), any()) }
        val unreadable =
            "catalog=remote: a namespace that does not exist was not reported missing, so its tables can't be shown complete " +
                "(missing_namespace_listed_views (unverified))"
        assertEquals(unreadable, record.diagnosticDetails["ownership_unreadable_sample"])
        assertTrue("default_folders_of_other_databases" in notChecked(record))
        assertTrue("other_session_catalogs" in notChecked(record))
        val summary = flow.summaryLines()
        assertTrue("  Unreadable   $unreadable" in summary)
        assertTrue("- $DB_FOLDER/orphan_hive" in summary)
        assertTrue("- $REST_FOLDER/orphan_rest" in summary)
    }

    @Test
    fun `a catalog of the session that lists no database is not probed`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to listOf("remote"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } returns emptyMap()
        every { flow.catalogDiscoveryService.missingNamespaceGaps("remote") } returns "missing_namespace_listed_views (unverified)"

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        verify(exactly = 0) { flow.catalogDiscoveryService.missingNamespaceGaps(any()) }
    }

    @Test
    fun `an error class without a simple name is named in full`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to emptyList())
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } throws object : IllegalStateException("denied") {}

        flow.run()

        val sample = flow.auditRecords.single().diagnosticDetails["ownership_unreadable_sample"].orEmpty()
        assertTrue(sample.startsWith("catalog=remote: the database list could not be read (com.iomete."), sample)
        assertFalse(sample.endsWith("()"), sample)
    }

    @Test
    fun `a REST namespace folder that cannot be read names its own database`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns
            mapOf("default" to WAREHOUSE, "archive" to "s3a://other/archive")
        every { flow.catalogDiscoveryService.restNamespaceRoot("views", "archive") } throws IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("other_database_storage_unknown", record.statusReason)
        verify { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales.db") }
        assertEquals(
            "catalog=views, database=archive: the REST namespace folder could not be read (IllegalStateException)",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    @Test
    fun `a table location that cannot be compared names that table`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns
            mapOf("sales" to DB_FOLDER, "archive" to "s3a://other/archive", "reports" to "s3a://other/reports")
        every { flow.catalogDiscoveryService.discoverTables(CATALOG, "archive") } returns
            listOf(DiscoveredTable(CATALOG, "archive", "blank", false, location = " "))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("other_database_storage_unknown", record.statusReason)
        verify { flow.catalogDiscoveryService.discoverTables(CATALOG, "reports") }
        assertEquals(
            "table $CATALOG.archive.blank: the location could not be read (IllegalArgumentException)",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    @Test
    fun `a database location that cannot be read names that database, not the database list`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("archive" to " ")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertEquals(
            "catalog=views, database=archive: the location has no scheme and bucket, and no absolute path to compare",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    @Test
    fun `a database location that cannot be read after another database was read names its own database`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns
            mapOf("default" to WAREHOUSE, "archive" to " ")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("other_database_storage_unknown", record.statusReason)
        verify { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales.db") }
        assertEquals(
            "catalog=views, database=archive: the location has no scheme and bucket, and no absolute path to compare",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    // The lookup for the folder with .db fails first. The folder without .db would need a different lookup that could
    // fail the same slow way, so it is not made: the database is blocked either way.
    @Test
    fun `when other storage under the first folder is unknown the second folder is not read`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales.db") } throws IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        verify(exactly = 0) { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales") }
        assertEquals(
            "catalog=views: table default.sales.db could not be read (IllegalStateException)",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    // The final check reads everything again, fresh. Within it, a failure under the first folder is not repeated for
    // the second.
    @Test
    fun `a catalog that fails at the final check is tried once there and blocks both folders`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "remote_t", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("remote" to emptyList())
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") } returns mapOf("reports" to "s3a://bucket/remote/reports") andThenThrows
            IllegalStateException("catalog init failed", java.net.ConnectException("Connection timed out"))
        every { flow.catalogDiscoveryService.discoverTables("remote", "reports") } returns
            listOf(DiscoveredTable("remote", "reports", "remote_t", false, location = "$REST_FOLDER/remote_t"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        // One complete read shared by both folders, then one failed read at the final check.
        verify(exactly = 2) { flow.catalogDiscoveryService.visibleDatabaseLocations("remote") }
        assertTrue("visible_storage_of_other_session_catalogs" in checks(record))
        assertTrue("final_recheck_before_deletion" in notChecked(record))
        assertEquals(
            "catalog=remote: the database list could not be read (ConnectException)",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    @Test
    fun `when other storage under the first folder is unknown at the final check the second folder is not read there`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales.db") } returns null andThenThrows
            IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        assertTrue("final_recheck_before_deletion" in notChecked(record))
        // Only the first read looks up the folder without .db. The final check stops at the folder with .db.
        verify(exactly = 1) { flow.catalogDiscoveryService.tableLocationIfExists("views", "default", "sales") }
    }

    @Test
    fun `when this catalog's storage under the first folder is unknown the second folder is not read`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns mapOf("sales" to DB_FOLDER, "default" to WAREHOUSE)
        every { flow.catalogDiscoveryService.tableLocationIfExists(CATALOG, "default", "sales.db") } throws IllegalStateException("denied")

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_database_storage_unknown", record.statusReason)
        assertTrue(record.deletedFolders.isEmpty())
        verify(exactly = 0) { flow.catalogDiscoveryService.tableLocationIfExists(CATALOG, "default", "sales") }
        assertEquals(
            "catalog=$CATALOG: table default.sales.db could not be read (IllegalStateException)",
            record.diagnosticDetails["ownership_unreadable_sample"],
        )
    }

    // An unresolved table leaves the paths known, so the second folder is still read. Its tables come from the read
    // made for the first folder.
    @Test
    fun `an unresolved table of another database is read once for both folders and blocks both`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"), dryRun = true)
        every { flow.catalogDiscoveryService.visibleDatabaseLocations(CATALOG) } returns
            mapOf("sales" to DB_FOLDER, "archive" to "$WAREHOUSE/archive.db")
        every { flow.catalogDiscoveryService.discoverTables(CATALOG, "archive") } returns
            listOf(
                DiscoveredTable(CATALOG, "archive", "broken", false, location = null, unresolvedReason = "metadata file is missing"),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("BLOCKED", record.status)
        assertEquals("other_table_unresolved", record.statusReason)
        assertTrue(flow.objectExists("$DB_FOLDER/orphan_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/orphan_rest/part-0.parquet"))
        verify(exactly = 1) { flow.catalogDiscoveryService.discoverTables(CATALOG, "archive") }
        // An unresolved table is reported as such, not as storage that could not be read.
        assertNull(record.diagnosticDetails["ownership_unreadable_sample"])
    }

    @Test
    fun `a run where every read succeeds names nothing as unreadable`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertNull(record.diagnosticDetails["ownership_unreadable_sample"])
        assertNull(record.diagnosticDetails["ownership_unreadable_truncated"])
        assertTrue(flow.summaryLines().none { it.startsWith("  Unreadable") })
    }

    @Test
    fun `a table that another catalog places in the folder without db before the final check keeps that folder`() {
        folders(DB_FOLDER, "t_hive", "orphan_hive")
        folders(REST_FOLDER, "t_rest", "late_t", "orphan_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("reports" to "$WAREHOUSE/reports.db")
        every { flow.catalogDiscoveryService.discoverTables("views", "reports") } returnsMany
            listOf(emptyList(), listOf(DiscoveredTable("views", "reports", "late_t", false, location = "$REST_FOLDER/late_t")))

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/late_t", "$REST_FOLDER/orphan_rest"), record.candidateFolders)
        assertEquals(listOf("$DB_FOLDER/orphan_hive", "$REST_FOLDER/orphan_rest"), record.deletedFolders)
        assertEquals("$REST_FOLDER/late_t", record.diagnosticDetails["folder_kept_at_final_check_paths_sample"])
        assertTrue(flow.objectExists("$REST_FOLDER/late_t/part-0.parquet"))
    }

    @Test
    fun `when the final check keeps every candidate in both roots nothing is deleted and the row counts them as kept`() {
        folders(DB_FOLDER, "t_hive", "late_hive")
        folders(REST_FOLDER, "t_rest", "late_rest")
        val flow = flow(tables = listOf("$DB_FOLDER/t_hive", "$REST_FOLDER/t_rest"))
        every { flow.catalogDiscoveryService.sessionCatalogWarehouses() } returns mapOf("views" to listOf(WAREHOUSE))
        every { flow.catalogDiscoveryService.visibleDatabaseLocations("views") } returns mapOf("reports" to "$WAREHOUSE/reports.db")
        every { flow.catalogDiscoveryService.discoverTables("views", "reports") } returnsMany
            listOf(
                emptyList(),
                listOf(
                    DiscoveredTable("views", "reports", "late_hive", false, location = "$DB_FOLDER/late_hive"),
                    DiscoveredTable("views", "reports", "late_rest", false, location = "$REST_FOLDER/late_rest"),
                ),
            )

        flow.run()

        val record = flow.auditRecords.single()
        assertEquals("SUCCESS", record.status)
        assertEquals(listOf("$DB_FOLDER/late_hive", "$REST_FOLDER/late_rest"), record.candidateFolders)
        assertTrue(record.deletedFolders.isEmpty())
        assertEquals("2", record.diagnosticDetails["folder_kept_at_final_check_count"])
        assertTrue("final_recheck_before_deletion" in checks(record))
        assertTrue(flow.objectExists("$DB_FOLDER/late_hive/part-0.parquet"))
        assertTrue(flow.objectExists("$REST_FOLDER/late_rest/part-0.parquet"))
        assertTrue("  Folders kept by the final check                  2" in flow.summaryLines())
    }

    private fun checks(record: CleanupAuditRecord): List<String> = record.diagnosticDetails.getValue("ownership_checks").split(",")

    private fun notChecked(record: CleanupAuditRecord): List<String> =
        record.diagnosticDetails.getValue("ownership_not_checked").split(",")

    private fun table(
        name: String,
        location: String,
        vararg writeLocations: String,
    ): DiscoveredTable = DiscoveredTable(CATALOG, "sales", name, isTemporary = false, location = location, writeLocations = writeLocations.toList())

    private fun folders(
        root: String,
        vararg children: String,
    ) {
        putFolder(root)
        children.forEach { putFolder("$root/$it", "part-0.parquet") }
    }

    private fun rootLines(record: CleanupAuditRecord): List<String> =
        record.diagnosticDetails["scan_roots_sample"].orEmpty().lines()

    private fun reportOnlyFolders(record: CleanupAuditRecord): List<String> =
        record.diagnosticDetails["report_only_folders_sample"]?.lines().orEmpty()

    private fun unresolved(
        name: String,
        knownLocation: String? = null,
    ): DiscoveredTable =
        DiscoveredTable(
            CATALOG,
            "sales",
            name,
            isTemporary = false,
            location = null,
            unresolvedReason = "metadata file is missing",
            knownLocation = knownLocation,
        )

    private fun database(
        tables: List<String>,
        unresolved: List<DiscoveredTable> = emptyList(),
    ): DiscoveredDatabase =
        DiscoveredDatabase(
            catalog = CATALOG,
            database = "sales",
            location = DB_FOLDER,
            tables =
                tables.mapIndexed { index, location ->
                    DiscoveredTable(CATALOG, "sales", "table_$index", isTemporary = false, location = location)
                } + unresolved,
        )

    private fun flow(
        tables: List<String>,
        unresolved: List<DiscoveredTable> = emptyList(),
        restNamespaceRoot: RestNamespaceRoot? = RestNamespaceRoot(REST_FOLDER, "derived"),
        dryRun: Boolean = false,
        maxCandidateFolders: Int = 100,
        excludeDatabaseFolders: List<String> = emptyList(),
        databases: List<String> = listOf("sales"),
        cleanRootsWithoutVisibleTables: Boolean = false,
    ): CleanupFlowHarness {
        val flow =
            CleanupFlowHarness(
                ApplicationConfig(
                    catalog = CATALOG,
                    databases = databases,
                    excludeDatabaseFolders = excludeDatabaseFolders,
                    dryRun = dryRun,
                    deleteEnabled = !dryRun,
                    maxCandidateFoldersPerDatabase = maxCandidateFolders,
                    cleanRootsWithoutVisibleTables = cleanRootsWithoutVisibleTables,
                ),
            )
        every { flow.catalogDiscoveryService.discoverDatabase(CATALOG, "sales") } returns database(tables, unresolved)
        every { flow.catalogDiscoveryService.sharedWarehouseRoots(CATALOG) } returns listOf(WAREHOUSE)
        every { flow.catalogDiscoveryService.restNamespaceRoot(CATALOG, "sales") } returns restNamespaceRoot
        return flow
    }
}
