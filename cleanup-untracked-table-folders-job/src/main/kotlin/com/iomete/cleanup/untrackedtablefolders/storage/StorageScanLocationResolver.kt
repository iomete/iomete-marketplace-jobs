package com.iomete.cleanup.untrackedtablefolders.storage

import com.iomete.cleanup.untrackedtablefolders.logging.SafeLogger
import com.iomete.cleanup.untrackedtablefolders.logging.SafeText
import jakarta.enterprise.context.ApplicationScoped
import org.apache.hadoop.fs.Path

// IOMETE stores lakehouse data in S3-compatible storage, Google Cloud Storage, or Azure storage.
private val SUPPORTED_STORAGE_SCHEMES = setOf("s3", "s3a", "s3n", "gs", "abfs", "abfss", "wasb", "wasbs")

enum class UnsafeScanRootReason(val code: String) {
    CATALOG_WAREHOUSE_UNKNOWN("catalog_warehouse_unknown"),
    DATABASE_LOCATION_IS_BUCKET_ROOT("database_location_is_bucket_root"),
    DATABASE_LOCATION_CONTAINS_WAREHOUSE_ROOT("database_location_contains_warehouse_root"),
    SCAN_ROOT_OUTSIDE_DATABASE_BOUNDARY("scan_root_outside_database_boundary"),
    INVALID_STORAGE_LOCATION("invalid_storage_location"),
}

const val MANAGED_ROOT_NOT_APPLICABLE = "not_applicable"
const val MANAGED_ROOT_USED = "used"
const val MANAGED_ROOT_REFUSED_PREFIX = "refused:"

fun managedRootRefused(reason: String): String = MANAGED_ROOT_REFUSED_PREFIX + reason

data class CleanupRoots(
    // The resolved root first when it is kept. Every location may delete.
    val locations: List<String>,
    val managedRootStatus: String,
)

class UnsafeScanRootException(
    val reason: UnsafeScanRootReason,
    message: String,
) : IllegalStateException(message)

@ApplicationScoped
class StorageScanLocationResolver {

    private val logger = SafeLogger.getLogger(StorageScanLocationResolver::class.java)

    fun resolve(
        databaseLocation: String,
        activeTableLocations: List<String>,
        sharedWarehouseRoots: List<String>,
    ): String {
        val databaseRoots = parsed(databaseLocation) { StoragePathUtils.allowedDatabaseRoots(databaseLocation) }

        validateDatabaseBoundary(
            databaseLocation = databaseLocation,
            databaseRoots = databaseRoots,
            sharedWarehouseRoots = sharedWarehouseRoots,
        )

        // s3:// and s3a:// spellings of one folder are one parent. The first spelling in sort order is kept.
        val inferredScanLocations =
            activeTableLocations
                .mapNotNull { location -> parsed(location) { StoragePathUtils.parentLocation(location) } }
                .sorted()
                .distinctBy { location -> parsed(location) { StoragePathUtils.normalizeLocation(location) } }

        val resolvedScanLocation =
            when (inferredScanLocations.size) {
                0 -> {
                    logger.warn(
                        "No active table locations were discovered for databaseLocation=$databaseLocation. Falling back to discovered database location for storage scan. This may miss untracked folders if the database location differs from the actual table storage root."
                    )
                    databaseLocation
                }
                1 -> inferredScanLocations.single()
                else -> {
                    logger.warn(
                        "Multiple active table parent locations were discovered for databaseLocation=$databaseLocation: $inferredScanLocations. Falling back to database location."
                    )
                    databaseLocation
                }
            }

        validateStorageScanLocation(
            databaseLocation = databaseLocation,
            databaseRoots = databaseRoots,
            storageScanLocation = resolvedScanLocation,
        )

        return resolvedScanLocation
    }

    // A database at `<db>.db` owns two folders: that location and the same path without `.db`, where the managed REST
    // catalog puts its tables. Both are cleanup roots when the catalog itself derives the second one, whichever of the
    // two holds the visible tables. A location guessed for an unresolved table is never passed here. resolve() has
    // already checked both against bucket and warehouse roots.
    fun cleanupRoots(
        resolvedScanLocation: String,
        databaseLocation: String,
        activeTableLocations: List<String>,
        derivedRestNamespaceRoot: () -> String?,
    ): CleanupRoots {
        val resolvedRoot = StoragePathUtils.normalizeLocation(resolvedScanLocation)
        val primaryOnly = { status: String -> CleanupRoots(listOf(resolvedScanLocation), status) }

        val databaseRoot = StoragePathUtils.normalizeLocation(databaseLocation)
        val twin = StoragePathUtils.allowedDatabaseRoots(databaseLocation).singleOrNull { it != databaseRoot }
        if (twin == null || resolvedRoot !in setOf(databaseRoot, twin)) {
            return primaryOnly(MANAGED_ROOT_NOT_APPLICABLE)
        }

        // The twin is this database's folder by two independent rules: the database location without .db, and the
        // folder the managed REST catalog derives for the namespace. So both folders are scanned even when every table
        // stored in one of them was dropped, which is when it holds most of what this job is for.
        val restRoot = derivedRestNamespaceRoot()?.let(StoragePathUtils::normalizeLocation)
        val refusal =
            when {
                restRoot == null -> "rest_root_not_derived"
                restRoot != twin -> "rest_root_differs"
                activeTableLocations.any { StoragePathUtils.isSameOrChildLocation(twin, it) } -> "table_at_or_above_root"
                activeTableLocations.any { StoragePathUtils.isSameOrChildLocation(databaseRoot, it) } -> "table_at_or_above_root"
                else -> null
            }
        val otherRoot = if (resolvedRoot == databaseRoot) twin else databaseRoot
        if (refusal != null) {
            logger.info("Not using $otherRoot as a second cleanup root for databaseLocation=$databaseLocation: $refusal")
            return primaryOnly(managedRootRefused(refusal))
        }

        // The second root keeps the resolved root's scheme, so candidates from both roots stay one filesystem target.
        val withScheme = { root: String -> Path(resolvedScanLocation.trim()).toUri().scheme?.let { "$it:${root.substringAfter(':')}" } ?: root }
        val holdsTable = { root: String -> activeTableLocations.any { StoragePathUtils.isSameOrChildLocation(it, root) } }
        // Roots that hold a visible table come first, so the audit row's storage_scan_location is one of them.
        val locations =
            if (holdsTable(resolvedRoot)) {
                listOf(resolvedScanLocation, withScheme(otherRoot))
            } else {
                listOf(withScheme(otherRoot), resolvedScanLocation)
            }
        return CleanupRoots(locations = locations, managedRootStatus = MANAGED_ROOT_USED)
    }

    private fun validateDatabaseBoundary(
        databaseLocation: String,
        databaseRoots: Set<String>,
        sharedWarehouseRoots: List<String>,
    ) {
        if (!parsed(databaseLocation) { StoragePathUtils.isQualifiedLocation(databaseLocation) }) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.INVALID_STORAGE_LOCATION,
                "Database location has no scheme or bucket, so it cannot be checked against the warehouse or table locations. databaseLocation=$databaseLocation",
            )
        }

        val scheme = StoragePathUtils.scheme(databaseLocation)
        if (scheme !in SUPPORTED_STORAGE_SCHEMES) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.INVALID_STORAGE_LOCATION,
                "Database location uses storage scheme '$scheme', which this job does not support. databaseLocation=$databaseLocation",
            )
        }

        if (databaseRoots.any { StoragePathUtils.isStorageRoot(it) }) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.DATABASE_LOCATION_IS_BUCKET_ROOT,
                "Database location is a bucket root and cannot bound a cleanup scan. databaseLocation=$databaseLocation, allowedRoots=$databaseRoots",
            )
        }

        if (sharedWarehouseRoots.isEmpty()) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.CATALOG_WAREHOUSE_UNKNOWN,
                "Catalog warehouse location is not configured, so the database location cannot be checked against it. databaseLocation=$databaseLocation",
            )
        }

        val unqualifiedWarehouseRoot =
            sharedWarehouseRoots.firstOrNull { warehouseRoot ->
                !parsed(warehouseRoot) { StoragePathUtils.isQualifiedLocation(warehouseRoot) }
            }

        if (unqualifiedWarehouseRoot != null) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.INVALID_STORAGE_LOCATION,
                "Catalog warehouse location has no scheme or bucket, so the database location cannot be checked against it. databaseLocation=$databaseLocation, warehouseRoot=$unqualifiedWarehouseRoot",
            )
        }

        // A database boundary that covers the warehouse root can also cover other databases.
        val coveredWarehouseRoot =
            sharedWarehouseRoots.firstOrNull { warehouseRoot ->
                parsed(warehouseRoot) { StoragePathUtils.isInsideAnyRoot(warehouseRoot, databaseRoots) }
            }

        if (coveredWarehouseRoot != null) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.DATABASE_LOCATION_CONTAINS_WAREHOUSE_ROOT,
                "Database location equals or contains the catalog warehouse root, where other databases live. databaseLocation=$databaseLocation, warehouseRoot=$coveredWarehouseRoot",
            )
        }
    }

    private fun validateStorageScanLocation(
        databaseLocation: String,
        databaseRoots: Set<String>,
        storageScanLocation: String,
    ) {
        val insideDatabaseBoundary =
            parsed(storageScanLocation) { StoragePathUtils.isInsideAnyRoot(storageScanLocation, databaseRoots) }

        if (!insideDatabaseBoundary) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.SCAN_ROOT_OUTSIDE_DATABASE_BOUNDARY,
                "Resolved storage scan location escapes database boundary. databaseLocation=$databaseLocation, storageScanLocation=$storageScanLocation, allowedRoots=$databaseRoots",
            )
        }
    }

    private fun <T> parsed(
        location: String,
        block: () -> T,
    ): T =
        try {
            block()
        } catch (error: IllegalArgumentException) {
            throw UnsafeScanRootException(
                UnsafeScanRootReason.INVALID_STORAGE_LOCATION,
                SafeText.text("Storage location cannot be parsed: $location (${error.message})"),
            )
        }
}
