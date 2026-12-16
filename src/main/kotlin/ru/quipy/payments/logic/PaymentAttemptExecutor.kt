package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.PriorityBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.math.ceil

class PaymentAttemptExecutor(accounts: List<PaymentAccountProperties>, meterRegistry: MeterRegistry) {
    companion object {
        private const val SUBMISSION_QUEUE_CAPACITY = 1_000
    }

    private val workerCount = accounts.sumOf { account ->
        val processingSeconds = account.averageProcessingTime.toMillis() / 1_000.0
        ceil(account.rateLimitPerSec * processingSeconds).toInt().coerceIn(1, account.parallelRequests)
    }.coerceAtLeast(1)
    private val submissionSlots = Semaphore(SUBMISSION_QUEUE_CAPACITY)
    private var sequence = 0L
    private val queue = PriorityBlockingQueue<Runnable>()
    private val executor = ThreadPoolExecutor(
        workerCount,
        workerCount,
        0L,
        TimeUnit.MILLISECONDS,
        queue,
        NamedThreadFactory("payment-attempt-executor"),
    )

    init {
        meterRegistry.gauge("payment.executor.workers", executor) { it.corePoolSize.toDouble() }
        meterRegistry.gauge("payment.executor.queued", queue) { it.size.toDouble() }
    }

    fun submit(task: () -> Unit) {
        if (!submissionSlots.tryAcquire()) {
            throw RejectedExecutionException("Payment submission queue is full")
        }
        try {
            enqueue(retry = false) {
                submissionSlots.release()
                task()
            }
        } catch (e: RejectedExecutionException) {
            submissionSlots.release()
            throw e
        }
    }

    fun retry(task: () -> Unit) {
        enqueue(retry = true, task = task)
    }

    @Synchronized
    fun shutdown() {
        executor.shutdown()
    }

    @Synchronized
    private fun enqueue(retry: Boolean, task: () -> Unit) {
        if (executor.isShutdown) throw RejectedExecutionException("Payment executor is shut down")
        val idleWorkers = executor.poolSize - executor.activeCount
        if (queue.size >= idleWorkers) {
            executor.prestartCoreThread()
        }
        queue.add(Attempt(retry, sequence++, task))
    }

    private class Attempt(
        private val retry: Boolean,
        private val sequence: Long,
        private val task: () -> Unit,
    ) : Runnable, Comparable<Attempt> {
        override fun run() = task()

        override fun compareTo(other: Attempt): Int {
            val priority = other.retry.compareTo(retry)
            return if (priority != 0) priority else sequence.compareTo(other.sequence)
        }
    }
}
