package ru.quipy.common.utils

import java.time.Duration
import java.util.concurrent.TimeUnit

class SlidingWindowRateLimiter(rate: Long, window: Duration) : RateLimiter {
    private val capacity = Math.toIntExact(rate).also { require(it > 0) }
    private val windowNanos = window.toNanos().also { require(it > 0) }
    private val grantedAt = LongArray(capacity)
    private var next = 0
    private var recorded = 0

    override fun tick(): Boolean = acquireOrWaitNanos() == 0L

    fun tickBlocking() {
        var wait = acquireOrWaitNanos()
        while (wait > 0) {
            TimeUnit.NANOSECONDS.sleep(wait)
            wait = acquireOrWaitNanos()
        }
    }

    @Synchronized
    fun estimatedDelayMillis(permits: Int): Long {
        if (permits <= 0) return 0
        val rank = permits - 1
        val slot = rank % capacity
        val unused = capacity - recorded
        val firstWait = if (slot < unused) 0L else {
            val index = ((next.toLong() + slot) % capacity).toInt()
            (windowNanos - (System.nanoTime() - grantedAt[index])).coerceAtLeast(0)
        }
        val waitNanos = firstWait + (rank / capacity) * windowNanos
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
            TimeUnit.NANOSECONDS.sleep(wait)
        }
        return false
    }

    @Synchronized
    private fun acquireOrWaitNanos(): Long {
        val now = System.nanoTime()
        if (recorded == capacity) {
            val wait = windowNanos - (now - grantedAt[next])
            if (wait > 0) return wait
        }
        grantedAt[next] = now
        next = (next + 1) % capacity
        if (recorded < capacity) recorded++
        return 0
    }
}
