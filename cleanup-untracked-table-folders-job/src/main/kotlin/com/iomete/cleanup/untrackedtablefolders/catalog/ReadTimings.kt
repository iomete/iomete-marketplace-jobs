package com.iomete.cleanup.untrackedtablefolders.catalog

import com.iomete.cleanup.untrackedtablefolders.logging.SafeLogger
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

/**
 * Run-wide counts and wall times of catalog and storage calls, by call kind, for the timing summary in the log.
 * A call's time includes any wait for a lock its client holds, such as the metastore client's.
 */
object ReadTimings {
    private val logger = SafeLogger.getLogger(ReadTimings::class.java)

    private class Stat {
        val count = LongAdder()
        val failures = LongAdder()
        val nanos = LongAdder()
        val maxNanos = AtomicLong()
    }

    private val stats = ConcurrentHashMap<String, Stat>()
    private val databases = ConcurrentHashMap<String, Pair<Long, Int>>()

    fun <T> time(kind: String, block: () -> T): T {
        val startedAt = System.nanoTime()
        var failed = true
        try {
            return block().also { failed = false }
        } finally {
            val elapsed = System.nanoTime() - startedAt
            val stat = stats.computeIfAbsent(kind) { Stat() }
            stat.count.increment()
            if (failed) stat.failures.increment()
            stat.nanos.add(elapsed)
            stat.maxNanos.accumulateAndGet(elapsed, ::maxOf)
        }
    }

    /** One database's table read, kept for the slowest-databases list. */
    fun database(name: String, nanos: Long, tables: Int) {
        databases[name] = nanos to tables
    }

    fun log(stage: String, slowestDatabases: Int = 15) {
        val calls =
            stats.entries.sortedByDescending { it.value.nanos.sum() }.joinToString("\n") { (kind, stat) ->
                val count = stat.count.sum()
                "  $kind calls=$count failed=${stat.failures.sum()} total_ms=${stat.nanos.sum() / 1_000_000} " +
                    "avg_ms=${if (count == 0L) 0 else stat.nanos.sum() / count / 1_000_000} max_ms=${stat.maxNanos.get() / 1_000_000}"
            }
        val slowest =
            databases.entries.sortedByDescending { it.value.first }.take(slowestDatabases).joinToString("\n") { (name, value) ->
                "  $name ms=${value.first / 1_000_000} tables=${value.second}"
            }
        val limit = CatalogCallLimit.shared
        logger.info(
            "Read timings after $stage (wall time per call, summed over threads; at most ${limit.peakInFlight} of ${limit.permits} " +
                "catalog service calls at once):\n$calls\nSlowest database reads:\n$slowest"
        )
    }
}
