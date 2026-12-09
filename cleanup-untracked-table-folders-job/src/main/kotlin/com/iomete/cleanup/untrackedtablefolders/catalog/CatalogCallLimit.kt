package com.iomete.cleanup.untrackedtablefolders.catalog

import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicInteger

/**
 * Caps how many calls the job makes to Iceberg catalog services at once, however many pools and threads make them.
 * A place is held for one client call only, so a call never waits for a place its own caller holds. Metastore calls
 * are not counted: Spark's client runs them one at a time under its own lock.
 */
class CatalogCallLimit(
    val permits: Int,
) {
    private val semaphore = Semaphore(permits)
    private val inFlight = AtomicInteger()
    private val peak = AtomicInteger()

    /** The most calls that ran at once. */
    val peakInFlight: Int get() = peak.get()

    fun <T> call(block: () -> T): T {
        try {
            semaphore.acquire()
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw e
        }
        try {
            peak.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
            return block()
        } finally {
            inFlight.decrementAndGet()
            semaphore.release()
        }
    }

    companion object {
        /** Shared by every catalog reader of the run. */
        val shared = CatalogCallLimit(CATALOG_READ_PARALLELISM)
    }
}
