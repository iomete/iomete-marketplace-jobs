package com.iomete.cleanup.untrackedtablefolders.catalog

import java.util.concurrent.atomic.AtomicInteger
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class CatalogCallLimitTest {
    private val pools = mutableListOf<CatalogReadPool>()

    @AfterEach
    fun close() = pools.forEach { it.close() }

    @Test
    fun `nested pools never make more calls at once than the limit`() {
        val limit = CatalogCallLimit(4)
        val outer = CatalogReadPool(6, "outer").also { pools += it }
        val inner = CatalogReadPool(6, "inner").also { pools += it }
        val running = AtomicInteger()
        val most = AtomicInteger()
        val call = {
            limit.call {
                most.accumulateAndGet(running.incrementAndGet(), ::maxOf)
                Thread.sleep(5)
                running.decrementAndGet()
            }
        }

        outer.map((1..12).toList()) { _ ->
            call()
            inner.map((1..6).toList()) { call() }
        }

        assertEquals(4, most.get())
        assertEquals(4, limit.peakInFlight)
    }

    @Test
    fun `a failed call gives its place back`() {
        val limit = CatalogCallLimit(1)

        assertThrows<IllegalStateException> { limit.call { throw IllegalStateException("catalog down") } }

        assertEquals("read", limit.call { "read" })
    }

    @Test
    fun `an interrupted wait fails the call and keeps the interrupt`() {
        val limit = CatalogCallLimit(1)
        val holding = java.util.concurrent.CountDownLatch(1)
        val release = java.util.concurrent.CountDownLatch(1)
        val holder = Thread { limit.call { holding.countDown(); release.await() } }.apply { start() }
        holding.await()
        var interrupted = false
        val waiter =
            Thread {
                runCatching { limit.call { } }.onFailure { interrupted = it is InterruptedException && Thread.currentThread().isInterrupted }
            }.apply { start() }

        waiter.interrupt()
        waiter.join()
        release.countDown()
        holder.join()

        assertTrue(interrupted)
    }
}
