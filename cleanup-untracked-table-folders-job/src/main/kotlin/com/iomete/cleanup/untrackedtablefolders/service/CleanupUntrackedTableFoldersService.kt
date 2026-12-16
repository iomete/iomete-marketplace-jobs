package com.iomete.cleanup.untrackedtablefolders.service

import com.iomete.cleanup.untrackedtablefolders.audit.CleanupAuditRecorder
import com.iomete.cleanup.untrackedtablefolders.audit.CleanupAuditTableService
import com.iomete.cleanup.untrackedtablefolders.audit.DeletionBlockReason
import com.iomete.cleanup.untrackedtablefolders.audit.OwnershipChecks
import com.iomete.cleanup.untrackedtablefolders.audit.StorageEvidence
import com.iomete.cleanup.untrackedtablefolders.candidate.HeldFolders
import com.iomete.cleanup.untrackedtablefolders.candidate.LiveIcebergTable
import com.iomete.cleanup.untrackedtablefolders.candidate.LiveIcebergTables
import com.iomete.cleanup.untrackedtablefolders.candidate.StorageHoldChecker
import com.iomete.cleanup.untrackedtablefolders.candidate.StorageHoldReason
import com.iomete.cleanup.untrackedtablefolders.candidate.StorageHolds
import com.iomete.cleanup.untrackedtablefolders.candidate.StorageFolderReconciliation
import com.iomete.cleanup.untrackedtablefolders.candidate.TooManyFoldersToInspectException
import com.iomete.cleanup.untrackedtablefolders.candidate.UntrackedFolderCandidateDetector
import com.iomete.cleanup.untrackedtablefolders.catalog.CATALOG_READ_PARALLELISM
import com.iomete.cleanup.untrackedtablefolders.catalog.CatalogReadPool
import com.iomete.cleanup.untrackedtablefolders.catalog.DatabaseNotFoundException
import com.iomete.cleanup.untrackedtablefolders.catalog.ReadProgress
import com.iomete.cleanup.untrackedtablefolders.catalog.ReadTimings
import com.iomete.cleanup.untrackedtablefolders.catalog.CatalogDiscoveryService
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredDatabase
import com.iomete.cleanup.untrackedtablefolders.catalog.DiscoveredTable
import com.iomete.cleanup.untrackedtablefolders.catalog.NO_DATABASE_FOLDER
import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.config.DELETION_MIN_AGE_HOURS
import com.iomete.cleanup.untrackedtablefolders.logging.CleanupSummary
import com.iomete.cleanup.untrackedtablefolders.logging.CleanupSummaryLogger
import com.iomete.cleanup.untrackedtablefolders.logging.NoVerifiedLocationSummary
import com.iomete.cleanup.untrackedtablefolders.logging.SafeLogger
import com.iomete.cleanup.untrackedtablefolders.logging.SafeText
import com.iomete.cleanup.untrackedtablefolders.logging.TooManyFoldersSummary
import com.iomete.cleanup.untrackedtablefolders.logging.CandidateCapSkip
import com.iomete.cleanup.untrackedtablefolders.logging.UnresolvedTableDetail
import com.iomete.cleanup.untrackedtablefolders.storage.CandidateDeletionGate
import com.iomete.cleanup.untrackedtablefolders.storage.CandidateDeletionResult
import com.iomete.cleanup.untrackedtablefolders.storage.CandidateInspectionOutcome
import com.iomete.cleanup.untrackedtablefolders.storage.CandidateSizeStatCollector
import com.iomete.cleanup.untrackedtablefolders.storage.CleanupRootListing
import com.iomete.cleanup.untrackedtablefolders.storage.DeletionFence
import com.iomete.cleanup.untrackedtablefolders.storage.ExcludePathResolver
import com.iomete.cleanup.untrackedtablefolders.storage.FenceKeepReason
import com.iomete.cleanup.untrackedtablefolders.storage.FenceStopCause
import com.iomete.cleanup.untrackedtablefolders.storage.ObjectStorageDiscoveryService
import com.iomete.cleanup.untrackedtablefolders.storage.OTHER_STORAGE_REUSE_MAX_AGE
import com.iomete.cleanup.untrackedtablefolders.storage.OtherStorageRecheck
import com.iomete.cleanup.untrackedtablefolders.storage.Ticker
import com.iomete.cleanup.untrackedtablefolders.storage.PartialDeletionException
import com.iomete.cleanup.untrackedtablefolders.storage.ScanPlanReport
import com.iomete.cleanup.untrackedtablefolders.storage.ScanRootOutcome
import com.iomete.cleanup.untrackedtablefolders.storage.StorageFolder
import com.iomete.cleanup.untrackedtablefolders.storage.StoragePathUtils
import com.iomete.cleanup.untrackedtablefolders.storage.StorageScanLocationPlanner
import com.iomete.cleanup.untrackedtablefolders.storage.StorageScanLocationResolver
import com.iomete.cleanup.untrackedtablefolders.storage.UnsafeScanRootException
import com.iomete.cleanup.untrackedtablefolders.storage.UnsafeScanRootReason
import com.iomete.cleanup.untrackedtablefolders.storage.MANAGED_ROOT_USED
import com.iomete.cleanup.untrackedtablefolders.storage.managedRootRefused
import jakarta.annotation.PreDestroy
import jakarta.enterprise.context.ApplicationScoped
import jakarta.inject.Inject
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

@ApplicationScoped
class CleanupUntrackedTableFoldersService {

    private val logger = SafeLogger.getLogger(CleanupUntrackedTableFoldersService::class.java)
    @Inject lateinit var config: ApplicationConfig
    @Inject lateinit var catalogDiscoveryService: CatalogDiscoveryService
    @Inject lateinit var objectStorageDiscoveryService: ObjectStorageDiscoveryService
    @Inject lateinit var untrackedFolderCandidateDetector: UntrackedFolderCandidateDetector
    @Inject lateinit var cleanupAuditTableService: CleanupAuditTableService
    @Inject lateinit var cleanupAuditRecorder: CleanupAuditRecorder
    @Inject lateinit var cleanupSummaryLogger: CleanupSummaryLogger
    @Inject lateinit var storageScanLocationResolver: StorageScanLocationResolver
    @Inject lateinit var excludePathResolver: ExcludePathResolver
    @Inject lateinit var candidateSizeStatCollector: CandidateSizeStatCollector
    @Inject lateinit var candidateDeletionGate: CandidateDeletionGate
    @Inject lateinit var storageScanLocationPlanner: StorageScanLocationPlanner
    @Inject lateinit var reportOnlyRootScanner: ReportOnlyRootScanner
    @Inject lateinit var storageHoldChecker: StorageHoldChecker

    /** How recent a read of other storage must be for the deletion fence to reuse it. Zero turns reuse off. */
    var otherStorageReuseMaxAge: Duration = OTHER_STORAGE_REUSE_MAX_AGE

    // Reads the tables of other databases. Results are used in database order, on the calling thread.
    private val otherTablesPool = CatalogReadPool(CATALOG_READ_PARALLELISM, "other-tables")

    @PreDestroy
    fun close() = otherTablesPool.close()

    fun run() {

        logger.info("Loaded cleanup config: $config")
        config.ageFloorWarning()?.let { logger.warn(it) }
        if (config.assumeCompleteCatalogs.isNotEmpty()) {
            logger.warn(
                "assume_complete_catalogs=${config.assumeCompleteCatalogs.sorted()}: the operator states these catalogs show every table " +
                    "that could store files in the cleanup roots. They are still read in full, but no longer hold folders as catalog_visibility_unverified."
            )
        }
        if (config.cleanRootsWithoutVisibleTables) {
            logger.warn(
                "clean_roots_without_visible_tables=true: a database folder that no visible table is stored in is cleaned like the other. " +
                    "A table stored there by a catalog outside the job's Spark session is not protected."
            )
        }
        if (config.deletePlainOutputFolders) {
            logger.warn(
                "delete_plain_output_folders=true: folders of only plain Spark output and no table metadata can be deleted after the other " +
                    "checks and the 72-hour confirmation. A dataset written and read by path under a cleanup root is not protected."
            )
        }
        if (config.dryRun && config.olderThanHours < DELETION_MIN_AGE_HOURS) {
            logger.info(
                "Dry run uses older_than_hours=${config.olderThanHours} as configured. Deletion mode uses at least " +
                    "$DELETION_MIN_AGE_HOURS hours, so the folders it would keep are reported as would_be_held_by_deletion_floor."
            )
        }
        val runId = UUID.randomUUID().toString()
        logger.info("Cleanup run id: $runId")
        cleanupAuditTableService.logRuntimeIdentityEnvVars()
        cleanupAuditTableService.prepareAuditDestination()

        var auditFailure: Throwable? = null
        val otherStorageIndex = OtherStorageIndex(catalogDiscoveryService, otherTablesPool, candidateDeletionGate.ticker)

        fun recordAudit(
            database: String,
            write: () -> Unit,
        ) {
            try {
                write()
            } catch (th: Throwable) {
                logger.error(
                    "Failed to write the cleanup audit row for catalog=${config.catalog}, database=$database. No further folders will be deleted in this run.",
                    th,
                )
                if (auditFailure == null) {
                    auditFailure = th
                }
            }
        }

        config.databases.forEach { database ->
            val databaseStartTime = Instant.now()
            var effectiveExcludedPathsForAudit = excludePathResolver.normalizedConfiguredExcludePaths()
            var unscannedTableLocationsForAudit: List<String>? = null
            var scanPlanForAudit: ScanPlanReport? = null
            var unresolvedTablesForAudit = emptyList<String>()
            var ownershipChecksForAudit = OwnershipChecks()
            try {
                val discoveredDatabase =
                    catalogDiscoveryService.discoverDatabase(
                        catalog = config.catalog,
                        database = database,
                    )
                logger.info(
                    "Discovered database: catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}, location=${discoveredDatabase.location}"
                )
                logger.info(
                    "Discovered ${discoveredDatabase.tables.size} active table(s) for catalog=${config.catalog}, database=$database"
                )
                discoveredDatabase.tables.forEach { table ->
                    logger.info(
                        "Active table discovered: catalog=${table.catalog}, database=${table.database}, table=${table.table}, isTemporary=${table.isTemporary}, location=${table.location}, provider=${table.provider}"
                    )
                }

                val unresolvedTableNames = discoveredDatabase.unresolvedTables.map { it.qualifiedName }.sorted()
                unresolvedTablesForAudit = unresolvedTableNames
                val unresolvedTableDetails =
                    discoveredDatabase.unresolvedTables.associate { table ->
                        table.qualifiedName to UnresolvedTableDetail(table.unresolvedReason.orEmpty(), table.knownLocation)
                    }

                if (unresolvedTableNames.isNotEmpty()) {
                    logger.warn(
                        "${unresolvedTableNames.size} catalog table(s) could not be resolved to a storage location. " +
                            "No folder in this database is eligible for deletion. " +
                            "catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                    )
                    unresolvedTableNames.forEach { logger.warn("Unresolved catalog table: $it") }
                }

                // With no verified location of a table that stores files, there is nothing to compare folders against,
                // so scanning cannot change the outcome.
                if (unresolvedTableNames.isNotEmpty() && discoveredDatabase.fileTableLocations.isEmpty()) {
                    logger.warn(
                        "Not scanning storage because no table that stores files has a verified storage location. " +
                            "catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}, totalCatalogTables=${discoveredDatabase.tables.size}"
                    )

                    cleanupSummaryLogger.logNoVerifiedLocationReport(
                        NoVerifiedLocationSummary(
                            catalog = discoveredDatabase.catalog,
                            database = discoveredDatabase.database,
                            discoveredDatabaseLocation = discoveredDatabase.location,
                            catalogTableCount = discoveredDatabase.tables.size,
                            unresolvedTableNames = unresolvedTableNames,
                            dryRun = config.dryRun,
                            unresolvedTableDetails = unresolvedTableDetails,
                            verifiedTableCount = discoveredDatabase.tables.count { it.location != null },
                        )
                    )

                    recordAudit(database) {
                        cleanupAuditRecorder.recordOwnershipUnverified(
                            runId = runId,
                            databaseStartTime = databaseStartTime,
                            catalogName = discoveredDatabase.catalog,
                            databaseName = discoveredDatabase.database,
                            discoveredDatabaseLocation = discoveredDatabase.location,
                            storageScanLocation = "",
                            activeTableCount = discoveredDatabase.tables.size.toLong(),
                            unresolvedTables = unresolvedTableNames,
                            activeTableLocations =
                                discoveredDatabase.tables
                                    .mapNotNull { it.location }
                                    .sorted(),
                            storageFolderPaths = emptyList(),
                            potentiallyUntrackedFolderPaths = emptyList(),
                            cutoffTime = null,
                            excludedPaths = excludePathResolver.normalizedConfiguredExcludePaths(),
                        )
                    }

                    return@forEach
                }

                if (discoveredDatabase.fileTableLocations.isEmpty()) {
                    logger.warn(
                        "Skipping cleanup because database has no active table that stores files at a discoverable location in the catalog. " +
                                "Cleanup requires at least one such table location to anchor the safety check. " +
                                "catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}, totalCatalogTables=${discoveredDatabase.tables.size}"
                    )

                    recordAudit(database) {
                        cleanupAuditRecorder.recordNoActiveTables(
                            runId = runId,
                            databaseStartTime = databaseStartTime,
                            catalogName = discoveredDatabase.catalog,
                            databaseName = discoveredDatabase.database,
                            discoveredDatabaseLocation = discoveredDatabase.location,
                            excludedPaths = excludePathResolver.normalizedConfiguredExcludePaths(),
                            activeTableCount = discoveredDatabase.tables.count { it.location != null }.toLong(),
                            activeTableLocations =
                                discoveredDatabase.tables
                                    .mapNotNull { it.location }
                                    .sorted(),
                        )
                    }

                    return@forEach
                }

                if (discoveredDatabase.location.isNullOrBlank()) {
                    logger.warn(
                        "Skipping storage folder discovery because database location is missing for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                    )

                    recordAudit(database) {
                        cleanupAuditRecorder.recordDatabaseLocationMissing(
                            runId = runId,
                            databaseStartTime = databaseStartTime,
                            catalogName = discoveredDatabase.catalog,
                            databaseName = discoveredDatabase.database,
                            discoveredDatabaseLocation = discoveredDatabase.location,
                            errorMessage = "Database location is missing; storage folder discovery was skipped.",
                            excludedPaths = excludePathResolver.normalizedConfiguredExcludePaths(),
                            activeTableCount = discoveredDatabase.tables.size.toLong(),
                            unresolvedTables = unresolvedTableNames,
                            activeTableLocations =
                                discoveredDatabase.tables
                                    .mapNotNull { it.location }
                                    .sorted(),
                        )
                    }
                } else {
                    val sharedWarehouseRoots = catalogDiscoveryService.sharedWarehouseRoots(discoveredDatabase.catalog)
                    val resolvedScanLocation =
                        try {
                            storageScanLocationResolver.resolve(
                                databaseLocation = discoveredDatabase.location,
                                activeTableLocations = discoveredDatabase.fileTableLocations,
                                sharedWarehouseRoots = sharedWarehouseRoots,
                            )
                        } catch (th: UnsafeScanRootException) {
                            logger.warn(
                                "Refusing to scan storage for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: reason=${th.reason.code}. ${th.message}"
                            )

                            val reportOnlyPlan =
                                reportOnlyPlanForRefusedDatabase(discoveredDatabase, th.reason, sharedWarehouseRoots)

                            recordAudit(database) {
                                cleanupAuditRecorder.recordUnsafeScanRoot(
                                    runId = runId,
                                    databaseStartTime = databaseStartTime,
                                    catalogName = discoveredDatabase.catalog,
                                    databaseName = discoveredDatabase.database,
                                    discoveredDatabaseLocation = discoveredDatabase.location,
                                    activeTableCount = discoveredDatabase.tables.size.toLong(),
                                    unresolvedTables = unresolvedTableNames,
                                    activeTableLocations =
                                        discoveredDatabase.tables
                                            .mapNotNull { it.location }
                                            .sorted(),
                                    reason = th.reason.code,
                                    errorMessage = th.message ?: th.reason.code,
                                    excludedPaths = excludePathResolver.normalizedConfiguredExcludePaths(),
                                    scanPlan = reportOnlyPlan,
                                )
                            }

                            return@forEach
                        }
                    val activeTableLocations =
                        discoveredDatabase.tables.mapNotNull { it.location }.sorted()
                    val fileTableLocations = discoveredDatabase.fileTableLocations.sorted()

                    val cleanupRoots =
                        storageScanLocationResolver.cleanupRoots(
                            resolvedScanLocation = resolvedScanLocation,
                            databaseLocation = discoveredDatabase.location,
                            activeTableLocations = fileTableLocations,
                            derivedRestNamespaceRoot = { derivedRestNamespaceRoot(discoveredDatabase) },
                        )
                    logger.info(
                        "Using storage scan location=${cleanupRoots.locations.joinToString()} for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}, discoveredDatabaseLocation=${discoveredDatabase.location}, managedRootStatus=${cleanupRoots.managedRootStatus}"
                    )

                    val cleanupRootListings = listCleanupRoots(discoveredDatabase.catalog, cleanupRoots.locations)
                    val listedRoots = cleanupRootListings.filter { it.outcome != ScanRootOutcome.LISTING_FAILED }
                    val listedRootLocations = listedRoots.map { it.location }
                    // The audit row keeps one storage_scan_location: the first cleanup root that was listed.
                    val storageScanLocation = listedRootLocations.first()
                    val managedRootStatus =
                        if (cleanupRootListings.any { it.outcome == ScanRootOutcome.LISTING_FAILED && it.location != resolvedScanLocation }) {
                            managedRootRefused(ScanRootOutcome.LISTING_FAILED.code)
                        } else {
                            cleanupRoots.managedRootStatus
                        }

                    // Cleanup roots never overlap, but a folder is still counted and deleted at most once.
                    val storageFolders =
                        listedRoots
                            .flatMap { it.folders }
                            .distinctBy { StoragePathUtils.normalizeLocation(it.path) }
                            .sortedBy { it.path }
                    logger.info(
                        "Discovered ${storageFolders.size} immediate storage folder(s) under storage scan location=${listedRootLocations.joinToString()}"
                    )
                    storageFolders.forEach { folder ->
                        logger.info(
                            "Storage folder discovered: path=${folder.path}"
                        )
                    }

                    val olderThanHours = config.effectiveOlderThanHours()
                    val ageCheckTime = Instant.now()
                    val cutoffTime = ageCheckTime.minus(Duration.ofHours(olderThanHours))

                    val cutoffTimeMillis = cutoffTime.toEpochMilli()
                    val deletionFloorCutoffMillis = ageCheckTime.minus(Duration.ofHours(DELETION_MIN_AGE_HOURS)).toEpochMilli()

                    logger.info(
                        "Applying older_than_hours=$olderThanHours (configured ${config.olderThanHours}, deletion-mode minimum $DELETION_MIN_AGE_HOURS); the newest object in a candidate folder must be at or before $cutoffTime"
                    )

                    val unscannedTableLocations =
                        fileTableLocations.filterNot { tableLocation ->
                            listedRootLocations.any { StoragePathUtils.isSameOrChildLocation(tableLocation, it) }
                        }

                    unscannedTableLocationsForAudit = unscannedTableLocations

                    if (unscannedTableLocations.isNotEmpty()) {
                        logger.warn(
                            "Storage scan covers part of the database only: ${unscannedTableLocations.size} table location(s) are outside storage scan location=${listedRootLocations.joinToString()} for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                        )
                    }

                    val scanPlan =
                        planStorageRoots(
                            discoveredDatabase = discoveredDatabase,
                            cleanupRoots = cleanupRoots.locations,
                            databaseLocation = discoveredDatabase.location,
                            sharedWarehouseRoots = sharedWarehouseRoots,
                            cleanupRootListings =
                                cleanupRootListings.associate { listing ->
                                    StoragePathUtils.normalizeLocation(listing.location) to
                                        CleanupRootListing(
                                            outcome = listing.outcome,
                                            folderCount = listing.folders.size.takeIf { listing.outcome == ScanRootOutcome.SCANNED },
                                        )
                                },
                        ).copy(cleanupRoots = listedRootLocations, managedRootStatus = managedRootStatus)

                    scanPlanForAudit = scanPlan

                    // Without a visible table under it, a cleanup root gives nothing to check ownership against. The two
                    // folders of one database are checked as a pair: they are both cleanup roots only when the database
                    // location and the managed REST catalog place this database there (StorageScanLocationResolver
                    // .cleanupRoots), so a visible table in either proves the catalog read sees this database, and the
                    // database is not blocked. The folders of the one without a table of its own are still held, unless
                    // the operator states no catalog outside the session stores tables there. A root listed alone needs
                    // its own table.
                    val rootHoldsTable = { root: String -> fileTableLocations.any { StoragePathUtils.isSameOrChildLocation(it, root) } }
                    val cleanupRootHasVisibleTable =
                        if (cleanupRoots.managedRootStatus == MANAGED_ROOT_USED) {
                            listedRootLocations.any(rootHoldsTable)
                        } else {
                            listedRootLocations.all(rootHoldsTable)
                        }
                    val rootsWithoutVisibleTable =
                        if (cleanupRoots.managedRootStatus == MANAGED_ROOT_USED && !config.cleanRootsWithoutVisibleTables) {
                            listedRootLocations.filterNot(rootHoldsTable)
                        } else {
                            emptyList()
                        }

                    val effectiveExcludedPaths =
                        listedRootLocations
                            .flatMap { root ->
                                excludePathResolver.effectiveExcludedPaths(
                                    database = discoveredDatabase.database,
                                    storageScanLocation = root,
                                )
                            }.distinct()
                            .sorted()

                    effectiveExcludedPathsForAudit = effectiveExcludedPaths

                    if (effectiveExcludedPaths.isNotEmpty()) {
                        logger.info(
                            "Using ${effectiveExcludedPaths.size} effective excluded path(s) for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                        )
                        effectiveExcludedPaths.forEach { excludedPath ->
                            logger.info("Effective excluded path: $excludedPath")
                        }
                    }

                    val storageFolderPaths = storageFolders.map { it.path }.sorted()

                    // A known location strictly inside a scan root covers at most one listed folder. A broader one would
                    // hide every folder, so it is not used for matching.
                    val (matchableKnownLocations, ignoredKnownLocations) =
                        discoveredDatabase.tables.mapNotNull { it.knownLocation }.partition { knownLocation ->
                            runCatching {
                                listedRootLocations.any { root ->
                                    StoragePathUtils.isSameOrChildLocation(knownLocation, root) &&
                                        StoragePathUtils.normalizeLocation(knownLocation) != StoragePathUtils.normalizeLocation(root)
                                }
                            }.getOrDefault(false)
                        }
                    if (ignoredKnownLocations.isNotEmpty()) {
                        logger.warn(
                            "Not using ${ignoredKnownLocations.size} unresolved table location(s) for folder matching because they are not inside storage scan location=${listedRootLocations.joinToString()}: $ignoredKnownLocations"
                        )
                    }

                    // A path without scheme and bucket is that path in any bucket, so it protects that path under every root.
                    val ownTableStorage =
                        discoveredDatabase.tables.flatMap { listOfNotNull(it.location) + it.writeLocations } + matchableKnownLocations +
                            discoveredDatabase.tables.flatMap { table -> listedRootLocations.flatMap { root -> table.unqualifiedPathsIn(root) } }

                    // Other storage is checked under every listed root that has folders. A check that fails under one
                    // root blocks deletion in all of them.
                    val checkedRoots = listedRoots.filter { it.folders.isNotEmpty() }.map { it.location }
                    val otherStorageReads = DatabaseOtherStorageReads(otherStorageIndex)
                    val unreadableOtherDatabaseStorage = mutableListOf<String>()

                    // A folder that this database's tables and the exclusions leave unowned needs the tables of every
                    // session catalog, so a catalog that can't be read blocks deletion. Its database list and the probe
                    // of its server take seconds, and later reads reuse the list, so they run before the database list
                    // of this catalog, which can take minutes.
                    val unreadableOtherCatalog =
                        if (
                            untrackedFolderCandidateDetector
                                .unmatchedFolders(
                                    storageFolders = storageFolders,
                                    activeTableLocations = ownTableStorage,
                                    excludedPaths = effectiveExcludedPaths,
                                    stage = "the check for folders that other storage could use",
                                ).isNotEmpty()
                        ) {
                            unreadableOtherCatalog(discoveredDatabase.catalog, otherStorageReads)
                        } else {
                            null
                        }

                    // Null when the storage of other databases cannot be established under any cleanup root.
                    val otherDatabaseStorage =
                        if (unreadableOtherCatalog != null) {
                            logger.warn(
                                "Not reading the other databases of catalog=${discoveredDatabase.catalog} for database=${discoveredDatabase.database}, " +
                                    "because another catalog of the Spark session can't be read, which blocks deletion: $unreadableOtherCatalog"
                            )
                            unreadableOtherDatabaseStorage.unknown(unreadableOtherCatalog)
                        } else {
                            pathsUnderEachRoot(checkedRoots) { root ->
                                otherDatabaseStorage(
                                    catalog = discoveredDatabase.catalog,
                                    database = discoveredDatabase.database,
                                    cleanupRoot = root,
                                    databaseLocations = otherStorageReads.databaseLocations(discoveredDatabase.catalog),
                                    unreadable = unreadableOtherDatabaseStorage,
                                )
                            }
                        }
                    otherDatabaseStorage.orEmpty().forEach { location ->
                        logger.warn("Protecting storage of another database under storage scan location=${listedRootLocations.joinToString()}: $location")
                    }

                    // Reading other tables describes every table the job can see, so it is skipped when no folder is
                    // left for them to protect, or when unknown storage of other databases already blocks deletion.
                    val otherTablesNeeded =
                        otherDatabaseStorage != null &&
                            untrackedFolderCandidateDetector
                                .unmatchedFolders(
                                    storageFolders = storageFolders,
                                    activeTableLocations = ownTableStorage,
                                    excludedPaths = effectiveExcludedPaths + otherDatabaseStorage,
                                    stage = "the check for folders that other tables could use",
                                ).isNotEmpty()
                    val otherTableStorage =
                        if (otherTablesNeeded) {
                            OtherTableStorage.readEachRoot(checkedRoots) { otherTableStorage(discoveredDatabase, it, otherStorageReads) }
                        } else {
                            OtherTableStorage(paths = emptyList(), unresolvedTables = emptyList())
                        }
                    val firstReadChecks =
                        OwnershipChecks(
                            otherDatabaseFolders = storageFolders.isNotEmpty() && otherDatabaseStorage != null,
                            otherTables = otherTablesNeeded && otherTableStorage.paths != null,
                            unreadableStorage = (unreadableOtherDatabaseStorage + otherTableStorage.unreadableStorage).distinct(),
                        )
                    ownershipChecksForAudit = firstReadChecks
                    otherTableStorage.paths.orEmpty().forEach { location ->
                        logger.warn("Protecting storage of another table or catalog under storage scan location=${listedRootLocations.joinToString()}: $location")
                    }
                    val protectedPaths = effectiveExcludedPaths + otherDatabaseStorage.orEmpty() + otherTableStorage.paths.orEmpty()

                    val detectedReconciliation =
                        try {
                            untrackedFolderCandidateDetector.detectCandidates(
                                storageFolders = storageFolders,
                                activeTableLocations = ownTableStorage,
                                excludedPaths = protectedPaths,
                                maxFoldersToInspect = config.maxFoldersToInspectPerDatabase(),
                                unresolvedTableCount = unresolvedTableNames.size,
                            )
                        } catch (th: TooManyFoldersToInspectException) {
                            val unresolvedOwnershipNote =
                                "${unresolvedTableNames.size} catalog table(s) also have unresolved storage ownership. Raising the limit will not make these folders deletable."
                                    .takeIf { unresolvedTableNames.isNotEmpty() }

                            logger.warn(
                                "Refusing to continue for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}. ${unresolvedOwnershipNote ?: "Narrow the scope or increase the limit explicitly."}",
                                th,
                            )
                            val candidateFolderPaths = th.folderPaths.sorted()

                            cleanupSummaryLogger.logTooManyFoldersReport(
                                TooManyFoldersSummary(
                                    catalog = discoveredDatabase.catalog,
                                    database = discoveredDatabase.database,
                                    discoveredDatabaseLocation = discoveredDatabase.location,
                                    storageScanLocation = storageScanLocation,
                                    cleanupRoots = listedRootLocations,
                                    catalogTableCount = discoveredDatabase.tables.size,
                                    verifiedTableCount = activeTableLocations.size,
                                    unresolvedTableNames = unresolvedTableNames,
                                    storageFolderCount = storageFolderPaths.size,
                                    unmatchedFolderPaths = candidateFolderPaths,
                                    maxFoldersToInspect = th.maxFoldersToInspect,
                                    dryRun = config.dryRun,
                                    unresolvedTableDetails = unresolvedTableDetails,
                                    ownershipChecks = firstReadChecks,
                                )
                            )

                            recordAudit(database) {
                                cleanupAuditRecorder.recordTooManyFoldersToInspect(
                                    runId = runId,
                                    databaseStartTime = databaseStartTime,
                                    catalogName = discoveredDatabase.catalog,
                                    databaseName = discoveredDatabase.database,
                                    discoveredDatabaseLocation = discoveredDatabase.location,
                                    storageScanLocation = storageScanLocation,
                                    activeTableCount = discoveredDatabase.tables.size.toLong(),
                                    unresolvedTables = unresolvedTableNames,
                                    activeTableLocations = activeTableLocations,
                                    storageFolderPaths = storageFolderPaths,
                                    candidateFolderPaths = candidateFolderPaths,
                                    cutoffTime = cutoffTime,
                                    excludedPaths = effectiveExcludedPaths,
                                    errorMessage = listOfNotNull(th.message ?: th::class.java.name, unresolvedOwnershipNote).joinToString(". "),
                                    unscannedTableLocations = unscannedTableLocations,
                                    scanPlan = scanPlan,
                                    ownershipChecks = firstReadChecks,
                                )
                            }

                            return@forEach
                        }

                    val detectedFolderPaths = detectedReconciliation.folders.map { it.path }.sorted()
                    val listingTime = Instant.now()
                    val candidateFolderStatistics =
                        candidateSizeStatCollector.collectPerFolder(
                            catalog = discoveredDatabase.catalog,
                            candidateFolderPaths = detectedFolderPaths,
                        )
                    val candidateSizeStatsByFolder = candidateFolderStatistics.statsByFolder

                    val ageCutoff =
                        untrackedFolderCandidateDetector.applyAgeCutoff(
                            reconciliation = detectedReconciliation,
                            folderStatistics = candidateFolderStatistics,
                            cutoffTimeMillis = cutoffTimeMillis,
                        )
                    val reconciliation = ageCutoff.reconciliation
                    val inspectionOutcomes = ageCutoff.inspectionOutcomes
                    val tooNewPaths = ageCutoff.tooNewPaths

                    // The tables read for this database's roots. Any read that was not complete leaves the set incomplete.
                    val liveIcebergTables =
                        LiveIcebergTables(
                            tables =
                                discoveredDatabase.tables.mapNotNull { table -> table.iceberg?.let { LiveIcebergTable(table.catalog, it) } } +
                                    otherTableStorage.liveIceberg,
                            complete =
                                unresolvedTableNames.isEmpty() && otherTablesNeeded && otherTableStorage.blockReason == null,
                            // Without an unowned folder there is nothing to hold.
                            unverifiedCatalogs =
                                if (otherTablesNeeded) {
                                    catalogDiscoveryService
                                        .catalogsWithUnverifiedVisibility(
                                            listOf(discoveredDatabase.catalog) + catalogDiscoveryService.sessionCatalogWarehouses().keys,
                                        ).filter { it !in config.assumeCompleteCatalogs }
                                } else {
                                    emptyList()
                                },
                        )
                    val history =
                        storageHoldChecker.readHistory(discoveredDatabase.catalog, discoveredDatabase.database, candidateFolderStatistics, listingTime)
                    val storageHolds =
                        if (reconciliation is StorageFolderReconciliation.DeletionEligible) {
                            val (inRootsWithoutTable, checkedFolders) =
                                reconciliation.folders.map { it.path }.sorted().partition { path ->
                                    rootsWithoutVisibleTable.any { StoragePathUtils.isSameOrChildLocation(path, it) }
                                }
                            storageHoldChecker.check(
                                catalog = discoveredDatabase.catalog,
                                database = discoveredDatabase.database,
                                eligibleFolders = checkedFolders,
                                statistics = candidateFolderStatistics,
                                history = history,
                                listingTime = listingTime,
                                live = liveIcebergTables,
                                deletePlainOutput = config.deletePlainOutputFolders,
                            ).plus(StorageHoldReason.ROOT_WITHOUT_VISIBLE_TABLE, inRootsWithoutTable)
                        } else {
                            StorageHolds(emptyMap(), history)
                        }
                    ReadTimings.log("the storage checks of catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}", slowestDatabases = 0)
                    storageHolds.pathsByReason.forEach { (reason, paths) ->
                        logger.info(
                            "Holding ${paths.size} folder(s) by storage check ${reason.code} for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: $paths"
                        )
                    }
                    val storage =
                        StorageEvidence(
                            fingerprints = candidateFolderStatistics.fingerprintsByFolder.mapValues { it.value.value }.takeIf { it.isNotEmpty() },
                            holds = storageHolds,
                        )

                    val unmatchedFolders = reconciliation.folders
                    logger.info(
                        "Detected ${unmatchedFolders.size} storage folder(s) with no verified catalog owner for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                    )

                    val unmatchedFolderPaths = unmatchedFolders.map { it.path }.sorted()
                    val candidateSizeStats =
                        candidateSizeStatCollector.sum(unmatchedFolderPaths.mapNotNull { candidateSizeStatsByFolder[it] })

                    unmatchedFolders.forEach { folder ->
                        logger.info("Storage folder with no verified catalog owner: path=${folder.path}")
                    }

                    // A dry run keeps the configured age, so it reports the folders that deletion mode would still keep.
                    val wouldBeHeldByDeletionFloorPaths =
                        if (config.dryRun) {
                            unmatchedFolderPaths.filter { path ->
                                candidateSizeStatsByFolder[path]?.newestObjectModificationTimeMillis?.let { it > deletionFloorCutoffMillis } ?: true
                            }
                        } else {
                            emptyList()
                        }

                    val firstBlockReason =
                        when {
                            reconciliation !is StorageFolderReconciliation.DeletionEligible -> null
                            auditFailure != null -> DeletionBlockReason.AUDIT_INTEGRITY_LOST
                            !cleanupRootHasVisibleTable -> DeletionBlockReason.CLEANUP_ROOT_HAS_NO_VISIBLE_TABLE
                            otherDatabaseStorage == null -> DeletionBlockReason.OTHER_DATABASE_STORAGE_UNKNOWN
                            else -> otherTableStorage.blockReason
                        }

                    val deletableReconciliation =
                        (reconciliation as? StorageFolderReconciliation.DeletionEligible)?.let { eligible ->
                            eligible.copy(folders = eligible.folders.filter { it.path !in storageHolds.heldPaths })
                        }

                    // The cap counts only the folders this run would delete, so held folders never stop the others. A block
                    // reason is checked before it everywhere, so a blocked database stays BLOCKED.
                    val candidateCapSkip =
                        deletableReconciliation?.folders
                            ?.takeIf { it.size > config.maxCandidateFoldersPerDatabase }
                            ?.let { due -> CandidateCapSkip(due.map { it.path }.sorted(), config.maxCandidateFoldersPerDatabase) }

                    // Before the first delete, a row names the folders about to go, so that a run that ends without its
                    // final row still keeps later runs from confirming them. A row that does not read back blocks.
                    val intentBlockReason =
                        if (!config.dryRun && firstBlockReason == null && candidateCapSkip == null && !deletableReconciliation?.folders.isNullOrEmpty()) {
                            recordAudit(database) {
                                cleanupAuditRecorder.recordDeletionIntent(
                                    runId = runId,
                                    databaseStartTime = databaseStartTime,
                                    catalogName = discoveredDatabase.catalog,
                                    databaseName = discoveredDatabase.database,
                                    discoveredDatabaseLocation = discoveredDatabase.location,
                                    storageScanLocation = storageScanLocation,
                                    folderPaths = deletableReconciliation.folders.map { it.path }.sorted(),
                                    cutoffTime = cutoffTime,
                                    excludedPaths = effectiveExcludedPaths,
                                    ownershipChecks = firstReadChecks,
                                    storage = storage,
                                )
                            }
                            val recorded =
                                try {
                                    cleanupAuditRecorder.deletionIntentRecorded(runId, discoveredDatabase.catalog, discoveredDatabase.database)
                                } catch (th: Exception) {
                                    logger.warn(
                                        "Could not read back the deletion intent row for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}",
                                        th,
                                    )
                                    false
                                }
                            DeletionBlockReason.DELETION_INTENT_NOT_RECORDED.takeUnless { recorded }
                        } else {
                            null
                        }
                    val blockBeforeDeletion = firstBlockReason ?: intentBlockReason

                    // The first read of other databases and catalogs is shared by the whole run, so another database can
                    // claim a candidate folder before this one deletes. The deletion fence reads it again before the
                    // first delete, reusing only reads that started at most OTHER_STORAGE_REUSE_MAX_AGE ago, and again,
                    // with nothing reused, before a folder once that read is older than the snapshot limit.
                    val rechecks = mutableListOf<OtherTableStorage>()

                    fun ownershipChecksAfterRechecks(): OwnershipChecks =
                        firstReadChecks.copy(
                            finalRecheck = rechecks.firstOrNull()?.paths != null,
                            unreadableStorage = (firstReadChecks.unreadableStorage + rechecks.flatMap { it.unreadableStorage }).distinct(),
                        )

                    fun logDeletionBlocked(
                        reason: DeletionBlockReason,
                        stage: String,
                    ) {
                        val detail =
                            when (reason) {
                                DeletionBlockReason.AUDIT_INTEGRITY_LOST -> "an audit write failed earlier in this run."
                                DeletionBlockReason.CLEANUP_ROOT_HAS_NO_VISIBLE_TABLE ->
                                    "no visible table is stored under storage scan location=${listedRootLocations.joinToString()}."
                                DeletionBlockReason.OTHER_DATABASE_STORAGE_UNKNOWN ->
                                    "the storage of other databases could not be established. Could not read: " +
                                        "${ownershipChecksAfterRechecks().unreadableStorage}."
                                DeletionBlockReason.OTHER_TABLE_UNRESOLVED ->
                                    "these tables of other databases or catalogs could not be resolved to a storage location: " +
                                        "${(rechecks.lastOrNull() ?: otherTableStorage).unresolvedTables}."
                                DeletionBlockReason.DELETION_INTENT_NOT_RECORDED ->
                                    "the deletion intent row could not be written or read back."
                                DeletionBlockReason.DELETION_STOPPED_BEFORE_FIRST_DELETE ->
                                    "the check right before the first delete stopped, and no delete was sent."
                            }
                        logger.warn(
                            "Not deleting any folder for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}$stage: $detail"
                        )
                    }

                    val deletionResult =
                        when (reconciliation) {
                            is StorageFolderReconciliation.DeletionEligible ->
                                if (blockBeforeDeletion != null) {
                                    logDeletionBlocked(blockBeforeDeletion, stage = "")
                                    CandidateDeletionResult()
                                } else if (candidateCapSkip != null) {
                                    logger.warn(
                                        "Not deleting any folder for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: " +
                                            "${candidateCapSkip.dueFolderPaths.size} folder(s) are due for deletion, which exceeds " +
                                            "max_candidate_folders_per_database=${candidateCapSkip.maxCandidateFolders}. Review them in the report below. " +
                                            "Protect folders to keep with exclude_paths, or raise the limit."
                                    )
                                    CandidateDeletionResult()
                                } else {
                                    // A dry run, or nothing left to delete, returns from the gate before any fence read.
                                    val deletesFolders = !config.dryRun && deletableReconciliation!!.folders.isNotEmpty()
                                    val recentOtherStorage =
                                        if (otherStorageReuseMaxAge.isZero || otherStorageReuseMaxAge.isNegative) {
                                            null
                                        } else {
                                            otherStorageIndex.snapshot(notBefore = candidateDeletionGate.ticker.nanos() - otherStorageReuseMaxAge.toNanos())
                                        }
                                    recentOtherStorage?.oldestReadStartedAt?.takeIf { deletesFolders }?.let { oldest ->
                                        logger.info(
                                            "Deletion check for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database} reuses " +
                                                "${recentOtherStorage.databaseLocations.size} database list(s) and ${recentOtherStorage.tables.size} table list(s) " +
                                                "of other storage, the oldest read ${(candidateDeletionGate.ticker.nanos() - oldest) / 1_000_000_000} s ago; " +
                                                "this database's tables are read again"
                                        )
                                    }
                                    val firstFenceRead = AtomicBoolean(true)
                                    try {
                                        candidateDeletionGate.deleteCandidates(
                                            catalog = discoveredDatabase.catalog,
                                            database = discoveredDatabase.database,
                                            reconciliation = deletableReconciliation!!,
                                            excludedPaths = protectedPaths,
                                            fence =
                                                DeletionFence(
                                                    inspectionFingerprints = candidateFolderStatistics.fingerprintsByFolder,
                                                    cutoffTimeMillis = cutoffTimeMillis,
                                                ) {
                                                    // Runs on the gate's worker thread and may outlive its wait, so the read is
                                                    // recorded, and its reads shared, only when the gate accepts it. The first
                                                    // read reuses the recent run-wide reads, copied on this thread beforehand.
                                                    val reused = if (firstFenceRead.getAndSet(false)) recentOtherStorage else null
                                                    val index = OtherStorageIndex(catalogDiscoveryService, otherTablesPool, candidateDeletionGate.ticker, reused)
                                                    val read =
                                                        finalOtherStorageCheck(
                                                            discoveredDatabase = discoveredDatabase,
                                                            cleanupRoots = checkedRoots,
                                                            firstReadPaths =
                                                                otherDatabaseStorage.orEmpty() + otherTableStorage.paths.orEmpty() +
                                                                    rechecks.flatMap { it.paths.orEmpty() },
                                                            reused = reused,
                                                            index = index,
                                                        )
                                                    OtherStorageRecheck(
                                                        read.paths,
                                                        read.unresolvedTables,
                                                        onAccepted = {
                                                            rechecks += read
                                                            otherStorageIndex.absorb(index.snapshot())
                                                        },
                                                        reusedReadStartedAt = reused?.oldestReadStartedAt,
                                                    )
                                                },
                                        ).let { it.copy(fence = it.fence.copy(ownershipRefreshCount = (rechecks.size - 1).coerceAtLeast(0))) }
                                    } catch (th: PartialDeletionException) {
                                        logger.error(
                                            "Deletion stopped for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: ${th.deletedPaths.size} folder(s) were deleted before the failure, deletedPaths=${th.deletedPaths}, failedPath=${th.failedPath}",
                                            th,
                                        )
                                        val ownershipChecks = ownershipChecksAfterRechecks()
                                        ownershipChecksForAudit = ownershipChecks

                                        recordAudit(database) {
                                            cleanupAuditRecorder.recordDeletionFailed(
                                                runId = runId,
                                                databaseStartTime = databaseStartTime,
                                                catalogName = discoveredDatabase.catalog,
                                                databaseName = discoveredDatabase.database,
                                                discoveredDatabaseLocation = discoveredDatabase.location,
                                                storageScanLocation = storageScanLocation,
                                                activeTableCount = discoveredDatabase.tables.size.toLong(),
                                                activeTableLocations = activeTableLocations,
                                                storageFolderPaths = storageFolderPaths,
                                                candidateFolderPaths = unmatchedFolderPaths,
                                                candidateSizeStats = candidateSizeStats,
                                                deletedFolderPaths = th.deletedPaths,
                                                deletedSizeStats =
                                                    candidateSizeStatCollector.sum(
                                                        th.deletedPaths.mapNotNull { candidateSizeStatsByFolder[it] }
                                                    ),
                                                failedFolderPath = th.failedPath,
                                                cutoffTime = cutoffTime,
                                                excludedPaths = effectiveExcludedPaths,
                                                unscannedTableLocations = unscannedTableLocations,
                                                scanPlan = scanPlan,
                                                inspectionOutcomes = inspectionOutcomes,
                                                notFoundAtDeletionPaths = th.notFoundPaths,
                                                error = th,
                                                ownershipChecks = ownershipChecks,
                                                deletionFence = th.fenceReport().copy(ownershipRefreshCount = (rechecks.size - 1).coerceAtLeast(0)),
                                                tooNewPaths = tooNewPaths,
                                                storage = storage,
                                            )
                                        }

                                        return@forEach
                                    } finally {
                                        ownershipChecksForAudit = ownershipChecksAfterRechecks()
                                        if (deletesFolders) {
                                            ReadTimings.log(
                                                "the deletion of catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}",
                                                slowestDatabases = 0,
                                            )
                                        }
                                    }
                                }

                            is StorageFolderReconciliation.OwnershipUnverified -> CandidateDeletionResult()
                        }
                    val ownershipChecks = ownershipChecksAfterRechecks()

                    val deletedFolders = deletionResult.deletedPaths
                    val fenceStop = deletionResult.fence.stop

                    // A stop before any delete was sent blocks the database, so the row keeps what was inspected and the
                    // confirmation of earlier runs: nothing changed in storage. Unknown other storage keeps the reason
                    // it would have at the first read. Every BLOCKED row means no delete was sent for the database in that
                    // run, which lets the next runs ignore its intent row (AuditHistory).
                    if (fenceStop != null && !deletionResult.deletedAnything) {
                        (fenceStop.error as? DatabaseNotFoundException)?.let { throw it }
                    }
                    val blockedAtRecheck =
                        if (fenceStop != null && !deletionResult.deletedAnything) {
                            rechecks.lastOrNull()?.blockReason?.takeIf { fenceStop.cause == FenceStopCause.OTHER_STORAGE_INCOMPLETE && fenceStop.error == null }
                                ?: DeletionBlockReason.DELETION_STOPPED_BEFORE_FIRST_DELETE
                        } else {
                            null
                        }
                    blockedAtRecheck?.let {
                        logger.warn(
                            "The check before the first delete stopped for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: ${fenceStop?.message}",
                            fenceStop?.error,
                        )
                        logDeletionBlocked(it, stage = " at the recheck before deletion")
                    }

                    if (fenceStop != null && blockedAtRecheck == null) {
                        logger.error(
                            "Deletion stopped at a safety recheck for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}: ${deletedFolders.size} folder(s) were deleted before it, deletedPaths=$deletedFolders, partialFolder=${deletionResult.fence.partialFolder?.describe()}: ${fenceStop.message}",
                            fenceStop.error,
                        )

                        recordAudit(database) {
                            cleanupAuditRecorder.recordDeletionStopped(
                                runId = runId,
                                databaseStartTime = databaseStartTime,
                                catalogName = discoveredDatabase.catalog,
                                databaseName = discoveredDatabase.database,
                                discoveredDatabaseLocation = discoveredDatabase.location,
                                storageScanLocation = storageScanLocation,
                                activeTableCount = discoveredDatabase.tables.size.toLong(),
                                activeTableLocations = activeTableLocations,
                                storageFolderPaths = storageFolderPaths,
                                candidateFolderPaths = unmatchedFolderPaths,
                                candidateSizeStats = candidateSizeStats,
                                deletedFolderPaths = deletedFolders,
                                deletedSizeStats = candidateSizeStatCollector.sum(deletedFolders.mapNotNull { candidateSizeStatsByFolder[it] }),
                                cutoffTime = cutoffTime,
                                excludedPaths = effectiveExcludedPaths,
                                unscannedTableLocations = unscannedTableLocations,
                                scanPlan = scanPlan,
                                inspectionOutcomes = inspectionOutcomes,
                                notFoundAtDeletionPaths = deletionResult.notFoundPaths,
                                error =
                                    IllegalStateException(
                                        "Deletion stopped at a safety recheck after ${deletedFolders.size} deleted folder(s)" +
                                            deletionResult.fence.partialFolder?.let { ", with folder ${it.folderPath} partly deleted" }.orEmpty() +
                                            ": ${fenceStop.message}",
                                        fenceStop.error,
                                    ),
                                ownershipChecks = ownershipChecks,
                                deletionFence = deletionResult.fence,
                                tooNewPaths = tooNewPaths,
                                storage = storage,
                            )
                        }

                        return@forEach
                    }
                    val deletionBlockReason = blockBeforeDeletion ?: blockedAtRecheck
                    val keptAtFinalCheckPaths = deletionResult.fence.keptPaths[FenceKeepReason.CLAIMED].orEmpty()

                    if (reconciliation is StorageFolderReconciliation.DeletionEligible) {
                        warnWhenEveryCandidateIsHeld(
                            catalog = discoveredDatabase.catalog,
                            database = discoveredDatabase.database,
                            detectedFolderPaths = detectedFolderPaths,
                            heldFolders = HeldFolders.of(inspectionOutcomes, tooNewPaths, deletionResult.fence, storageHolds),
                            gonePaths = inspectionOutcomes[CandidateInspectionOutcome.FOLDER_NOT_FOUND].orEmpty() + deletionResult.notFoundPaths,
                        )
                    }

                    val deletedSizeStats =
                        candidateSizeStatCollector.sum(deletedFolders.mapNotNull { candidateSizeStatsByFolder[it] })

                    if (deletedFolders.isNotEmpty()) {
                        logger.warn(
                            "Deleted ${deletedFolders.size} untracked table folder(s) for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}"
                        )
                        deletedFolders.forEach { deletedFolder ->
                            logger.warn("Deleted untracked table folder: path=$deletedFolder")
                        }
                    }

                    cleanupSummaryLogger.logCleanupSummary(
                        CleanupSummary(
                            catalog = discoveredDatabase.catalog,
                            database = discoveredDatabase.database,
                            discoveredDatabaseLocation = discoveredDatabase.location,
                            storageScanLocation = storageScanLocation,
                            cleanupRoots = listedRootLocations,
                            catalogTableCount = discoveredDatabase.tables.size,
                            unresolvedTableNames = unresolvedTableNames,
                            activeTableLocations = activeTableLocations,
                            storageFolderPaths = storageFolderPaths,
                            excludedPaths = effectiveExcludedPaths,
                            unmatchedFolderPaths = unmatchedFolderPaths,
                            unmatchedSizeStats = candidateSizeStats,
                            dryRun = config.dryRun,
                            deletionEligible = reconciliation is StorageFolderReconciliation.DeletionEligible,
                            deletionBlockReason = deletionBlockReason,
                            deletedFolderPaths = deletedFolders,
                            deletedSizeStats = deletedSizeStats,
                            unscannedTableLocations = unscannedTableLocations,
                            scanPlan = scanPlan,
                            inspectionOutcomes = inspectionOutcomes,
                            notFoundAtDeletionPaths = deletionResult.notFoundPaths,
                            unresolvedTableDetails = unresolvedTableDetails,
                            keptAtFinalCheckPaths = keptAtFinalCheckPaths,
                            ownershipChecks = ownershipChecks,
                            wouldBeHeldByDeletionFloorPaths = wouldBeHeldByDeletionFloorPaths,
                            deletionFence = deletionResult.fence,
                            tooNewPaths = tooNewPaths,
                            storageHolds = storageHolds,
                            candidateCapSkip = candidateCapSkip,
                        )
                    )

                    when (reconciliation) {
                        is StorageFolderReconciliation.DeletionEligible ->
                            if (deletionBlockReason != null) {
                                recordAudit(database) {
                                    cleanupAuditRecorder.recordDeletionBlocked(
                                        reason = deletionBlockReason,
                                        runId = runId,
                                        databaseStartTime = databaseStartTime,
                                        catalogName = discoveredDatabase.catalog,
                                        databaseName = discoveredDatabase.database,
                                        discoveredDatabaseLocation = discoveredDatabase.location,
                                        storageScanLocation = storageScanLocation,
                                        activeTableCount = discoveredDatabase.tables.size.toLong(),
                                        activeTableLocations = activeTableLocations,
                                        storageFolderPaths = storageFolderPaths,
                                        candidateFolderPaths = unmatchedFolderPaths,
                                        candidateSizeStats = candidateSizeStats,
                                        cutoffTime = cutoffTime,
                                        excludedPaths = effectiveExcludedPaths,
                                        unscannedTableLocations = unscannedTableLocations,
                                        scanPlan = scanPlan,
                                        inspectionOutcomes = inspectionOutcomes,
                                        ownershipChecks = ownershipChecks,
                                        wouldBeHeldByDeletionFloorPaths = wouldBeHeldByDeletionFloorPaths,
                                        deletionFence = deletionResult.fence,
                                        tooNewPaths = tooNewPaths,
                                        storage = storage,
                                    )
                                }
                            } else if (candidateCapSkip != null) {
                                recordAudit(database) {
                                    cleanupAuditRecorder.recordTooManyCandidateFolders(
                                        dueFolderPaths = candidateCapSkip.dueFolderPaths,
                                        runId = runId,
                                        databaseStartTime = databaseStartTime,
                                        catalogName = discoveredDatabase.catalog,
                                        databaseName = discoveredDatabase.database,
                                        discoveredDatabaseLocation = discoveredDatabase.location,
                                        storageScanLocation = storageScanLocation,
                                        activeTableCount = discoveredDatabase.tables.size.toLong(),
                                        activeTableLocations = activeTableLocations,
                                        storageFolderPaths = storageFolderPaths,
                                        candidateFolderPaths = unmatchedFolderPaths,
                                        candidateSizeStats = candidateSizeStats,
                                        cutoffTime = cutoffTime,
                                        excludedPaths = effectiveExcludedPaths,
                                        unscannedTableLocations = unscannedTableLocations,
                                        scanPlan = scanPlan,
                                        inspectionOutcomes = inspectionOutcomes,
                                        ownershipChecks = ownershipChecks,
                                        wouldBeHeldByDeletionFloorPaths = wouldBeHeldByDeletionFloorPaths,
                                        tooNewPaths = tooNewPaths,
                                        storage = storage,
                                    )
                                }
                            } else {
                                recordAudit(database) {
                                    cleanupAuditRecorder.recordSuccess(
                                        runId = runId,
                                        databaseStartTime = databaseStartTime,
                                        catalogName = discoveredDatabase.catalog,
                                        databaseName = discoveredDatabase.database,
                                        discoveredDatabaseLocation = discoveredDatabase.location,
                                        storageScanLocation = storageScanLocation,
                                        activeTableCount = discoveredDatabase.tables.size.toLong(),
                                        activeTableLocations = activeTableLocations,
                                        storageFolderPaths = storageFolderPaths,
                                        candidateFolderPaths = unmatchedFolderPaths,
                                        candidateSizeStats = candidateSizeStats,
                                        deletedFolderPaths = deletedFolders,
                                        deletedSizeStats = deletedSizeStats,
                                        cutoffTime = cutoffTime,
                                        excludedPaths = effectiveExcludedPaths,
                                        unscannedTableLocations = unscannedTableLocations,
                                        scanPlan = scanPlan,
                                        inspectionOutcomes = inspectionOutcomes,
                                        notFoundAtDeletionPaths = deletionResult.notFoundPaths,
                                        keptAtFinalCheckPaths = keptAtFinalCheckPaths,
                                        ownershipChecks = ownershipChecks,
                                        wouldBeHeldByDeletionFloorPaths = wouldBeHeldByDeletionFloorPaths,
                                        deletionFence = deletionResult.fence,
                                        tooNewPaths = tooNewPaths,
                                        storage = storage,
                                    )
                                }
                            }

                        is StorageFolderReconciliation.OwnershipUnverified ->
                            recordAudit(database) {
                                cleanupAuditRecorder.recordOwnershipUnverified(
                                    runId = runId,
                                    databaseStartTime = databaseStartTime,
                                    catalogName = discoveredDatabase.catalog,
                                    databaseName = discoveredDatabase.database,
                                    discoveredDatabaseLocation = discoveredDatabase.location,
                                    storageScanLocation = storageScanLocation,
                                    activeTableCount = discoveredDatabase.tables.size.toLong(),
                                    unresolvedTables = unresolvedTableNames,
                                    activeTableLocations = activeTableLocations,
                                    storageFolderPaths = storageFolderPaths,
                                    potentiallyUntrackedFolderPaths = unmatchedFolderPaths,
                                    cutoffTime = cutoffTime,
                                    excludedPaths = effectiveExcludedPaths,
                                    unscannedTableLocations = unscannedTableLocations,
                                    scanPlan = scanPlan,
                                    inspectionOutcomes = inspectionOutcomes,
                                    ownershipChecks = ownershipChecks,
                                    wouldBeHeldByDeletionFloorPaths = wouldBeHeldByDeletionFloorPaths,
                                    tooNewPaths = tooNewPaths,
                                    storage = storage,
                                )
                            }
                    }
                }
            } catch (th: DatabaseNotFoundException) {
                logger.warn(
                    "Configured database was not found; skipping cleanup for catalog=${config.catalog}, database=$database"
                )
                logger.debug(
                    "Configured database was not found details for catalog=${config.catalog}, database=$database",
                    th,
                )

                recordAudit(database) {
                    cleanupAuditRecorder.recordDatabaseNotFound(
                        runId = runId,
                        database = database,
                        databaseStartTime = databaseStartTime,
                        error = th,
                        ownershipChecks = ownershipChecksForAudit,
                    )
                }
            } catch (th: Throwable) {
                logger.error("Cleanup failed for catalog=${config.catalog}, database=$database", th)

                recordAudit(database) {
                    cleanupAuditRecorder.recordFailed(
                        runId = runId,
                        database = database,
                        databaseStartTime = databaseStartTime,
                        excludedPaths = effectiveExcludedPathsForAudit,
                        unscannedTableLocations = unscannedTableLocationsForAudit,
                        scanPlan = scanPlanForAudit,
                        unresolvedTables = unresolvedTablesForAudit,
                        error = th,
                        ownershipChecks = ownershipChecksForAudit,
                    )
                }
            }
        }

        auditFailure?.let { throw AuditIntegrityLostException(it) }

        if (config.dryRun) {
            logger.info(
                "Dry-run discovery and candidate detection completed. No deletion was performed."
            )
        } else {
            logger.warn(
                "Deletion mode completed. Candidate folders were deleted only when they passed the configured safety checks."
            )
        }
    }

    // A folder that was gone is not held, and a database-level block is logged on its own, so this fires only when the
    // per-folder holds alone leave nothing to delete.
    private fun warnWhenEveryCandidateIsHeld(
        catalog: String,
        database: String,
        detectedFolderPaths: List<String>,
        heldFolders: HeldFolders,
        gonePaths: List<String>,
    ) {
        if (heldFolders.count == 0 || (detectedFolderPaths - heldFolders.paths - gonePaths.toSet()).isNotEmpty()) {
            return
        }
        logger.warn(
            "None of the ${detectedFolderPaths.size} folder(s) with no verified catalog owner is eligible for deletion for " +
                "catalog=$catalog, database=$database. Held by reason: ${heldFolders.countsText(", ")}." +
                gonePaths.distinct().size.takeIf { it > 0 }?.let { " Already gone: $it." }.orEmpty()
        )
    }

    // A database's location and REST namespace folder are where its tables go by default, not claims on
    // everything below them. Inside the cleanup root they are protected whole. Above it, only the table that Hive
    // placement would put on the root's path matters; REST folders add a unique suffix, so that table cannot be
    // found by name and the storage is unknown. database is this job's database in that catalog, or null for another
    // catalog.
    private fun otherDatabaseStorage(
        catalog: String,
        database: String?,
        cleanupRoot: String,
        databaseLocations: Result<Map<String, String?>>,
        unreadable: MutableList<String>,
    ): List<String>? {
        var reading = "catalog=$catalog: the database list"
        try {
            val root = StoragePathUtils.normalizeLocation(cleanupRoot)
            val locations = databaseLocations.getOrThrow()
            val otherDatabases =
                otherDatabases(locations.keys, database)
                    ?: return unreadable.unknown("catalog=$catalog: more than one database matches $database by letter case")

            return locations
                .filterKeys { it in otherDatabases }
                .flatMap { (otherDatabase, location) ->
                    reading = "catalog=$catalog, database=$otherDatabase: the location"
                    if (location == null) {
                        return unreadable.unknown("catalog=$catalog, database=$otherDatabase: the location could not be read")
                    }
                    // Read, with no folder of its own. Its tables are read one by one and protect their own folders.
                    if (location == NO_DATABASE_FOLDER) {
                        return@flatMap emptyList()
                    }
                    // A location without scheme and bucket is that path in any bucket, so it is placed in the root's.
                    val placedLocation =
                        StoragePathUtils.inBucketOf(location, root)
                            ?: return unreadable.unknown(
                                "catalog=$catalog, database=$otherDatabase: the location has no scheme and bucket, and no absolute path to compare",
                            )
                    val hiveRoot = StoragePathUtils.normalizeLocation(placedLocation)
                    reading = "catalog=$catalog, database=$otherDatabase: the REST namespace folder"
                    val restNamespaceRoot = catalogDiscoveryService.restNamespaceRoot(catalog, otherDatabase)
                    // The managed REST catalog stores this database under <warehouse>/<database>. With no warehouse in
                    // the session, that folder is unknown and could be the cleanup root.
                    if (restNamespaceRoot?.status == "no_warehouse") {
                        logger.warn(
                            "Catalog=$catalog is a managed REST catalog with no warehouse in the Spark session, so the folder of database=$otherDatabase is unknown"
                        )
                        return unreadable.unknown("catalog=$catalog: a managed REST catalog with no warehouse in the Spark session")
                    }
                    val restRoot = restNamespaceRoot?.location?.let(StoragePathUtils::normalizeLocation)

                    listOfNotNull(hiveRoot, restRoot).flatMap { storage ->
                        when {
                            StoragePathUtils.isSameOrChildLocation(storage, root) -> listOf(storage)
                            !StoragePathUtils.isSameOrChildLocation(root, storage) -> emptyList()
                            storage == restRoot ->
                                return unreadable.unknown(
                                    "catalog=$catalog, database=$otherDatabase: its REST namespace folder holds the cleanup root"
                                )
                            else -> {
                                val folderOnRootPath = root.removePrefix("$storage/").substringBefore('/')
                                reading = "catalog=$catalog: table $otherDatabase.$folderOnRootPath"
                                val tableLocation =
                                    catalogDiscoveryService.tableLocationIfExists(catalog, otherDatabase, folderOnRootPath)
                                if (tableLocation != null && !StoragePathUtils.isQualifiedLocation(tableLocation)) {
                                    return unreadable.unknown("$reading: the location has no scheme and bucket")
                                }
                                listOfNotNull(tableLocation)
                            }
                        }
                    }
                }
        } catch (error: Exception) {
            logger.warn("Could not establish the storage of other databases for catalog=$catalog, cleanup root=$cleanupRoot", error)
            return unreadable.unknown("$reading could not be read (${rootCauseName(error)})")
        }
    }

    // The first other catalog of the session whose tables can't be read, as the reason; null when none is known yet.
    // A catalog that lists no database has no tables to read, so it is not probed. A failure to list the session's
    // catalogs is left to the full read.
    private fun unreadableOtherCatalog(
        catalog: String,
        reads: OtherStorageReads,
    ): String? {
        val otherCatalogs = runCatching { catalogDiscoveryService.sessionCatalogWarehouses().keys.filter { it != catalog } }.getOrElse { return null }
        otherCatalogs.forEach { other ->
            val databases =
                reads.databaseLocations(other).getOrElse { error ->
                    logger.warn("Could not read the database list of catalog=$other", error)
                    return "catalog=$other: the database list could not be read (${rootCauseName(error)})"
                }
            if (databases.isNotEmpty()) {
                val gaps =
                    runCatching { catalogDiscoveryService.missingNamespaceGaps(other) }.getOrElse { error ->
                        logger.warn("Could not check how catalog=$other answers a namespace that does not exist", error)
                        return "catalog=$other: the tables could not be read (${rootCauseName(error)})"
                    }
                if (gaps != null) {
                    return "catalog=$other: a namespace that does not exist was not reported missing, so its tables can't be shown complete ($gaps)"
                }
            }
        }
        return null
    }

    // The listing shows how the catalog treats letter case: an exact name is this database; otherwise one entry that
    // differs only in case is this database as the catalog normalized it. More than one is ambiguous, which gives null.
    private fun otherDatabases(
        databases: Set<String>,
        database: String?,
    ): Set<String>? {
        if (database == null) {
            return databases
        }
        val sameName = databases.filter { it.equals(database, ignoreCase = true) }
        val ownName = sameName.firstOrNull { it == database } ?: sameName.singleOrNull()
        if (ownName == null && sameName.isNotEmpty()) {
            return null
        }
        return databases - setOfNotNull(ownName)
    }

    // Any table of another database, or of any other session catalog, can be stored in the root after a rename, a
    // register or an explicit location, whatever bucket its warehouse is in. So every session catalog is read, and a
    // failure in any of them leaves the storage unknown. A table with unknown storage could be anywhere. Tables hidden
    // from the job and catalogs outside its session are not seen.
    private fun otherTableStorage(
        discoveredDatabase: DiscoveredDatabase,
        cleanupRoot: String,
        reads: OtherStorageReads,
    ): OtherTableStorage {
        val startedAt = System.nanoTime()
        var reading = "the catalogs of the Spark session"
        try {
            val root = StoragePathUtils.normalizeLocation(cleanupRoot)
            val otherCatalogs = catalogDiscoveryService.sessionCatalogWarehouses().filterKeys { it != discoveredDatabase.catalog }
            if (otherCatalogs.isNotEmpty()) {
                logger.info(
                    "Reading ${otherCatalogs.size} other catalog(s) of the Spark session for cleanup root=$cleanupRoot: " +
                        otherCatalogs.entries.joinToString { (catalog, warehouses) -> "$catalog (${catalogReadReason(warehouses, root)})" }
                )
            }

            val paths = mutableListOf<String>()
            val unreadable = mutableListOf<String>()
            otherCatalogs.forEach { (catalog, warehouses) ->
                reading = "catalog=$catalog: the warehouse setting"
                paths += warehouses.filter { StoragePathUtils.isSameOrChildLocation(it, root) }.map(StoragePathUtils::normalizeLocation)
                paths += otherDatabaseStorage(catalog, null, root, reads.databaseLocations(catalog), unreadable)
                    ?: return OtherTableStorage(null, emptyList(), unreadable)
            }

            // Other catalogs first: they are smaller, and a failure there stops the reads before the larger catalog.
            val databases =
                (otherCatalogs.keys.map { it to null } + (discoveredDatabase.catalog to discoveredDatabase.database))
                    .flatMap { (catalog, database) ->
                        reading = "catalog=$catalog: the database list"
                        val names = otherDatabases(reads.databaseLocations(catalog).getOrThrow().keys, database)
                            ?: return OtherTableStorage(
                                null,
                                emptyList(),
                                listOf("catalog=$catalog: more than one database matches $database by letter case"),
                            )
                        names.map { catalog to it }
                    }
            reading = "the tables of other databases"
            logger.info("Reading the tables of ${databases.size} other database(s) for cleanup root=$cleanupRoot")
            val tableReads = databases.zip(reads.tables(databases))
            ReadTimings.log("reading the tables of other databases for cleanup root=$cleanupRoot")
            // The failure that stopped the reads is reported, not a database left unread because of it.
            (tableReads.firstOrNull { (_, read) -> read.isFailure && read.exceptionOrNull() !is NotReadAfterFailure } ?: tableReads.firstOrNull { it.second.isFailure })
                ?.let { (database, read) ->
                    reading = "catalog=${database.first}, database=${database.second}: the tables"
                    read.getOrThrow()
                }
            val tables = tableReads.flatMap { it.second.getOrThrow() }
            paths +=
                tables.flatMap { table ->
                    reading = "table ${table.qualifiedName}: the location"
                    table.pathsUnder(root)
                }

            logger.info(
                "Checked ${tables.size} table(s) of other databases and ${otherCatalogs.size} other catalog(s) for cleanup root=$cleanupRoot " +
                    "in ${(System.nanoTime() - startedAt) / 1_000_000} ms"
            )
            return OtherTableStorage(
                paths.distinct().sorted(),
                tables.filter { it.isUnresolved }.map { it.qualifiedName }.sorted(),
                liveIceberg = tables.mapNotNull { table -> table.iceberg?.let { LiveIcebergTable(table.catalog, it) } },
            )
        } catch (error: Exception) {
            logger.warn("Could not read the tables of other databases for catalog=${discoveredDatabase.catalog}, cleanup root=$cleanupRoot", error)
            return OtherTableStorage(null, emptyList(), listOf("$reading could not be read (${rootCauseName(error)})"))
        }
    }

    // Why a catalog of the session is read for a cleanup root. Warehouse values are not logged, because a REST catalog
    // can name its warehouse with a catalog name instead of a storage path.
    private fun catalogReadReason(
        warehouses: List<String>,
        root: String,
    ): String =
        when {
            warehouses.isEmpty() -> "no warehouse setting"
            warehouses.any { StoragePathUtils.isQualifiedLocation(it) && StoragePathUtils.isSameBucket(it, root) } -> "warehouse in the same bucket"
            warehouses.all { StoragePathUtils.isQualifiedLocation(it) } -> "warehouse in another bucket"
            else -> "warehouse is not a storage path"
        }

    // The same checks as the first read under every cleanup root. Only the reads in [reused] are not made again; the
    // lookups of tables named like a cleanup root's path are. Paths are null when any of it could not be read under any
    // root. [index] holds the reads it used, for later databases.
    private fun finalOtherStorageCheck(
        discoveredDatabase: DiscoveredDatabase,
        cleanupRoots: List<String>,
        firstReadPaths: List<String>,
        reused: OtherStorageSnapshot?,
        index: OtherStorageIndex = OtherStorageIndex(catalogDiscoveryService, otherTablesPool, candidateDeletionGate.ticker, reused),
    ): OtherTableStorage {
        val reads = DatabaseOtherStorageReads(index)
        val storage =
            OtherTableStorage.readEachRoot(cleanupRoots) { cleanupRoot ->
                val unreadable = mutableListOf<String>()
                val databaseStorage =
                    otherDatabaseStorage(
                        catalog = discoveredDatabase.catalog,
                        database = discoveredDatabase.database,
                        cleanupRoot = cleanupRoot,
                        databaseLocations = reads.databaseLocations(discoveredDatabase.catalog),
                        unreadable = unreadable,
                    ) ?: return@readEachRoot OtherTableStorage(null, emptyList(), unreadable)
                val tableStorage = otherTableStorage(discoveredDatabase, cleanupRoot, reads)
                tableStorage.copy(paths = tableStorage.paths?.let { databaseStorage + it })
            }

        (storage.paths.orEmpty() - firstReadPaths.toSet()).forEach { location ->
            logger.warn("Protecting storage found at the final check before deletion, under storage scan location=${cleanupRoots.joinToString()}: $location")
        }
        return storage
    }

    // One cleanup root keeps the strict listing, where a missing or unreadable root fails the database. With two, a
    // root that cannot be listed is left out and the other is still cleaned. Only when none can be listed does the
    // database fail.
    private fun listCleanupRoots(
        catalog: String,
        roots: List<String>,
    ): List<CleanupRootFolders> {
        roots.singleOrNull()?.let { root ->
            return listOf(CleanupRootFolders(root, ScanRootOutcome.SCANNED, objectStorageDiscoveryService.listImmediateChildFolders(catalog, root)))
        }

        val failures = mutableListOf<Exception>()
        val listings =
            roots.map { root ->
                try {
                    objectStorageDiscoveryService.listImmediateChildFoldersIfPresent(catalog, root)
                        ?.let { CleanupRootFolders(root, ScanRootOutcome.SCANNED, it) }
                        ?: CleanupRootFolders(root, ScanRootOutcome.ABSENT, emptyList())
                } catch (error: Exception) {
                    logger.warn("Could not list cleanup root for catalog=$catalog, root=$root. Nothing under it is deleted in this run.", error)
                    failures += error
                    CleanupRootFolders(root, ScanRootOutcome.LISTING_FAILED, emptyList())
                }
            }

        if (failures.size == roots.size) {
            throw failures.first().also { first -> failures.drop(1).forEach(first::addSuppressed) }
        }
        return listings
    }

    // Only a folder this catalog derives for the database can make the folder without .db a cleanup root.
    private fun derivedRestNamespaceRoot(discoveredDatabase: DiscoveredDatabase): String? =
        try {
            catalogDiscoveryService
                .restNamespaceRoot(discoveredDatabase.catalog, discoveredDatabase.database)
                ?.takeIf { it.status == "derived" }
                ?.location
                ?.takeIf { it.isNotBlank() }
        } catch (error: Exception) {
            logger.warn(
                "Could not derive the REST namespace root for catalog=${discoveredDatabase.catalog}, database=${discoveredDatabase.database}, so it is not used as a cleanup root",
                error,
            )
            null
        }

    // Report-only planning must never change deletion, so a failure here is only reported.
    private fun planStorageRoots(
        discoveredDatabase: DiscoveredDatabase,
        cleanupRoots: List<String>,
        databaseLocation: String?,
        sharedWarehouseRoots: List<String>,
        cleanupRootListings: Map<String, CleanupRootListing> = emptyMap(),
    ): ScanPlanReport {
        val catalog = discoveredDatabase.catalog
        val database = discoveredDatabase.database
        val activeTableLocations = discoveredDatabase.fileTableLocations.sorted()

        return try {
            val restRoot = catalogDiscoveryService.restNamespaceRoot(catalog, database)
            if (restRoot != null && restRoot.location == null) {
                logger.warn(
                    "REST namespace root was not derived for catalog=$catalog, database=$database: ${restRoot.status}. Only visible table locations cover that catalog's storage."
                )
            }

            val roots =
                storageScanLocationPlanner.plan(
                    cleanupRoots = cleanupRoots,
                    databaseLocation = databaseLocation,
                    restNamespaceRoot = restRoot?.location?.takeIf { it.isNotBlank() },
                    approvedRoots = config.reportOnlyStorageRoots[database].orEmpty(),
                    activeTableLocations = activeTableLocations,
                    warehouseRoots = (sharedWarehouseRoots + catalogDiscoveryService.knownWarehouseRoots()).distinct(),
                )

            reportOnlyRootScanner
                .scan(
                    catalog = catalog,
                    database = database,
                    roots = roots,
                    activeTableLocations = activeTableLocations,
                    cleanupRootListings = cleanupRootListings,
                    ownedLocations = discoveredDatabase.tables.mapNotNull { it.location },
                )
                .copy(
                    restNamespaceRootStatus = restRoot?.status,
                    unresolvedTableCount = discoveredDatabase.unresolvedTables.size,
                )
        } catch (error: Exception) {
            logger.warn("Could not plan report-only storage roots for catalog=$catalog, database=$database", error)
            ScanPlanReport(roots = emptyList(), uncoveredTableLocations = emptyList(), planningError = SafeText.errorMessage(error, withClassName = true))
        }
    }

    // A refused database keeps its SKIPPED row; report-only roots are added only when their scope can still be checked.
    private fun reportOnlyPlanForRefusedDatabase(
        discoveredDatabase: DiscoveredDatabase,
        reason: UnsafeScanRootReason,
        sharedWarehouseRoots: List<String>,
    ): ScanPlanReport? {
        val databaseLocation =
            when (reason) {
                UnsafeScanRootReason.SCAN_ROOT_OUTSIDE_DATABASE_BOUNDARY -> discoveredDatabase.location
                UnsafeScanRootReason.DATABASE_LOCATION_IS_BUCKET_ROOT,
                UnsafeScanRootReason.DATABASE_LOCATION_CONTAINS_WAREHOUSE_ROOT,
                -> null
                UnsafeScanRootReason.CATALOG_WAREHOUSE_UNKNOWN,
                UnsafeScanRootReason.INVALID_STORAGE_LOCATION,
                -> return null
            }

        return planStorageRoots(
            discoveredDatabase = discoveredDatabase,
            cleanupRoots = emptyList(),
            databaseLocation = databaseLocation,
            sharedWarehouseRoots = sharedWarehouseRoots,
        ).also { cleanupSummaryLogger.logScanPlan(discoveredDatabase.catalog, discoveredDatabase.database, it) }
    }
}

// paths is null when any of it could not be read, and unreadableStorage then says what.
private data class OtherTableStorage(
    val paths: List<String>?,
    val unresolvedTables: List<String>,
    val unreadableStorage: List<String> = emptyList(),
    val liveIceberg: List<LiveIcebergTable> = emptyList(),
) {
    val blockReason: DeletionBlockReason?
        get() =
            when {
                paths == null -> DeletionBlockReason.OTHER_DATABASE_STORAGE_UNKNOWN
                unresolvedTables.isNotEmpty() -> DeletionBlockReason.OTHER_TABLE_UNRESOLVED
                else -> null
            }

    companion object {
        // One read per cleanup root. A root that could not be read leaves the paths of every root unknown.
        fun combine(perRoot: List<OtherTableStorage>): OtherTableStorage =
            OtherTableStorage(
                paths = if (perRoot.any { it.paths == null }) null else perRoot.flatMap { it.paths.orEmpty() }.distinct().sorted(),
                unresolvedTables = perRoot.flatMap { it.unresolvedTables }.distinct().sorted(),
                unreadableStorage = perRoot.flatMap { it.unreadableStorage }.distinct(),
                liveIceberg = perRoot.flatMap { it.liveIceberg }.distinct(),
            )

        // Reads the roots in order and stops at the first one whose storage is unknown. combine() would leave every
        // root unknown anyway, so reading the rest could only repeat the wait, for example a catalog connect timeout.
        fun readEachRoot(
            roots: List<String>,
            read: (String) -> OtherTableStorage,
        ): OtherTableStorage {
            val perRoot = mutableListOf<OtherTableStorage>()
            for (root in roots) {
                val storage = read(root)
                perRoot += storage
                if (storage.paths == null) {
                    break
                }
            }
            return combine(perRoot)
        }
    }
}

// The storage paths found under every root, or null at the first root where they are unknown. Unknown storage under
// one root blocks deletion under all of them, so the other roots are not read.
private fun pathsUnderEachRoot(
    roots: List<String>,
    read: (String) -> List<String>?,
): List<String>? {
    val paths = mutableListOf<String>()
    roots.forEach { root -> paths += read(root) ?: return null }
    return paths.distinct()
}

private fun MutableList<String>.unknown(reason: String): Nothing? {
    add(reason)
    return null
}

// The class of the innermost cause, for example ConnectException. Messages stay in the WARN log, sanitized, because
// they can hold connection details.
private fun rootCauseName(error: Throwable): String =
    generateSequence(error) { it.cause?.takeIf { cause -> cause !== it } }.take(MAX_CAUSE_DEPTH).last().javaClass.let {
        it.simpleName.ifBlank { it.name }
    }

private const val MAX_CAUSE_DEPTH = 20

private interface OtherStorageReads {
    fun databaseLocations(catalog: String): Result<Map<String, String?>>

    /** One result per (catalog, database), in the same order. */
    fun tables(databases: List<Pair<String, String>>): List<Result<List<DiscoveredTable>>>
}

// A database not read because the read of another one failed. That failure is the one reported.
private class NotReadAfterFailure : IllegalStateException("Not read, because the read of another database failed")

private class TimedRead<T>(
    val value: T,
    /** Ticker time when the read started. */
    val startedAt: Long,
)

// Complete reads of other storage, as they were when read. Never changed once made, so a worker thread can read it.
private class OtherStorageSnapshot(
    val databaseLocations: Map<String, TimedRead<Map<String, String?>>>,
    val tables: Map<Pair<String, String>, TimedRead<List<DiscoveredTable>>>,
) {
    val oldestReadStartedAt: Long?
        get() = (databaseLocations.values + tables.values).minOfOrNull { it.startedAt }
}

// A complete read is kept and shared by every configured database, because it can describe every visible table.
// A failed read, or one with an unreadable database location or an unresolved table, is not kept, so a brief failure
// does not block the databases processed after it. It still blocks the database that read it. Each read keeps the
// ticker time it started, so the deletion fence reuses only recent ones. [seed] starts the index with such reads.
private class OtherStorageIndex(
    private val catalogDiscoveryService: CatalogDiscoveryService,
    private val pool: CatalogReadPool,
    private val ticker: Ticker,
    seed: OtherStorageSnapshot? = null,
) : OtherStorageReads {
    private val databaseLocations = seed?.databaseLocations.orEmpty().toMutableMap()
    private val tables = seed?.tables.orEmpty().toMutableMap()

    override fun databaseLocations(catalog: String): Result<Map<String, String?>> {
        databaseLocations[catalog]?.let { return Result.success(it.value) }
        val startedAt = ticker.nanos()
        return runCatching { catalogDiscoveryService.visibleDatabaseLocations(catalog) }
            .onSuccess { if (null !in it.values) databaseLocations[catalog] = TimedRead(it, startedAt) }
    }

    /** The kept reads that started at or after [notBefore], or all of them. Ticker times are compared by difference. */
    fun snapshot(notBefore: Long? = null): OtherStorageSnapshot =
        OtherStorageSnapshot(
            databaseLocations.filterValues { notBefore == null || it.startedAt - notBefore >= 0 },
            tables.filterValues { notBefore == null || it.startedAt - notBefore >= 0 },
        )

    /** Keeps each read of [newer] that started later than the one kept for the same catalog or database. */
    fun absorb(newer: OtherStorageSnapshot) {
        newer.databaseLocations.forEach { (key, read) -> if (databaseLocations[key].let { it == null || read.startedAt - it.startedAt > 0 }) databaseLocations[key] = read }
        newer.tables.forEach { (key, read) -> if (tables[key].let { it == null || read.startedAt - it.startedAt > 0 }) tables[key] = read }
    }

    // Reads run on the pool. After the first failure, databases not yet started are left unread, since the storage is
    // unknown anyway. The maps are only touched on this thread.
    override fun tables(databases: List<Pair<String, String>>): List<Result<List<DiscoveredTable>>> {
        val toRead = databases.distinct().filter { it !in tables }
        val startedAt = ticker.nanos()
        val failed = AtomicBoolean()
        val progress = ReadProgress("Reading the tables of other databases", toRead.size)
        val readOne = { (catalog, database): Pair<String, String> ->
            if (failed.get()) {
                Result.failure(NotReadAfterFailure())
            } else {
                val readStartedAt = System.nanoTime()
                runCatching { catalogDiscoveryService.discoverTables(catalog, database) }
                    .onSuccess { ReadTimings.database("$catalog.$database", System.nanoTime() - readStartedAt, it.size) }
                    .onFailure { failed.set(true) }
                    .also { progress.itemDone() }
            }
        }
        // Only catalogs whose clients are known to be safe to share are read in parallel; the rest one at a time, first.
        val safeCatalogs = toRead.map { it.first }.distinct().filter { catalogDiscoveryService.concurrentReadSafe(it) }.toSet()
        val (parallel, sequential) = toRead.partition { it.first in safeCatalogs }
        val byDatabase = (sequential.map { it to readOne(it) } + parallel.zip(pool.map(parallel, readOne))).toMap()
        check(byDatabase.size == toRead.size) { "Read ${byDatabase.size} table lists for ${toRead.size} databases" }
        byDatabase.forEach { (database, result) -> result.onSuccess { if (it.none(DiscoveredTable::isUnresolved)) tables[database] = TimedRead(it, startedAt) } }
        return databases.map { database -> byDatabase[database] ?: Result.success(tables.getValue(database).value) }
    }
}

// The reads of one database under all of its cleanup roots, dropped when the database is done. The run-wide index
// keeps only complete reads, so without this a table list with an unresolved table, or a database list where only
// this database's location is unreadable, would be read again for the second root. Each ownership read of the
// deletion fence starts its own instance; only its first read is seeded with recent run-wide reads.
private class DatabaseOtherStorageReads(
    private val source: OtherStorageReads,
) : OtherStorageReads {
    private val databaseLocations = mutableMapOf<String, Result<Map<String, String?>>>()
    private val tables = mutableMapOf<Pair<String, String>, Result<List<DiscoveredTable>>>()

    override fun databaseLocations(catalog: String): Result<Map<String, String?>> =
        databaseLocations.getOrPut(catalog) { source.databaseLocations(catalog) }

    override fun tables(databases: List<Pair<String, String>>): List<Result<List<DiscoveredTable>>> {
        val toRead = databases.distinct().filter { it !in tables }
        if (toRead.isNotEmpty()) {
            val read = source.tables(toRead)
            check(read.size == toRead.size) { "Read ${read.size} table lists for ${toRead.size} databases" }
            toRead.zip(read).forEach { (database, result) -> tables[database] = result }
        }
        return databases.map { tables.getValue(it) }
    }
}

private data class CleanupRootFolders(
    val location: String,
    val outcome: ScanRootOutcome,
    val folders: List<StorageFolder>,
)

class AuditIntegrityLostException(
    cause: Throwable,
) : IllegalStateException(
    "An audit write failed during this run, so no folders were deleted in the databases processed after it.",
    cause,
)
