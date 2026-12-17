package ru.quipy.common.utils

import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport

class SlidingWindowRateLimiter(rate: Long, window: Duration) : RateLimiter {
    private val capacity = Math.toIntExact(rate).also { require(it > 0) }
    private val windowNanos = window.toNanos().also { require(it > 0) }
    private val intervalNanos = (windowNanos - 1) / capacity + 1
    private val grantedAt = LongArray(capacity)
    private var next = 0
    private var recorded = 0
    private var nextGrantAt = System.nanoTime()

    override fun tick(): Boolean = acquireOrWaitNanos() == 0L

    fun tickBlocking() {
        var wait = acquireOrWaitNanos()
        while (wait > 0) {
            waitForPermit(wait)
            wait = acquireOrWaitNanos()
        }
    }

    @Synchronized
    fun estimatedDelayMillis(permits: Int): Long {
        if (permits <= 0) return 0
        val now = System.nanoTime()
        val rank = permits - 1
        val slot = rank % capacity
        val unused = capacity - recorded
        val firstWait = if (slot < unused) 0L else {
            val index = ((next.toLong() + slot) % capacity).toInt()
            (windowNanos - (now - grantedAt[index])).coerceAtLeast(0)
        }
        val windowWait = firstWait + (rank / capacity) * windowNanos
        val pacingWait = (nextGrantAt - now).coerceAtLeast(0) + rank * intervalNanos
        val waitNanos = maxOf(windowWait, pacingWait)
        return TimeUnit.NANOSECONDS.toMillis(waitNanos + 999_999L)
    }

    fun tickBlocking(timeoutMillis: Long): Boolean {
        if (timeoutMillis <= 0) return false
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
        while (System.nanoTime() - deadline < 0) {
            val wait = acquireOrWaitNanos()
            if (wait == 0L) return true
            val remaining = deadline - System.nanoTime()
            if (wait >= remaining) return false
            waitForPermit(wait)
        }
        return false
    }

    @Synchronized
    private fun acquireOrWaitNanos(): Long {
        val now = System.nanoTime()
        val windowWait = if (recorded == capacity) windowNanos - (now - grantedAt[next]) else 0L
        val pacingWait = nextGrantAt - now
        val wait = maxOf(windowWait, pacingWait)
        if (wait > 0) return wait

        nextGrantAt = if (pacingWait > -intervalNanos) nextGrantAt + intervalNanos else now + intervalNanos
        grantedAt[next] = now
        next = (next + 1) % capacity
        if (recorded < capacity) recorded++
        return 0
    }

    private fun waitForPermit(nanos: Long) {
        LockSupport.parkNanos(nanos)
        if (Thread.interrupted()) throw InterruptedException()
    }
}
