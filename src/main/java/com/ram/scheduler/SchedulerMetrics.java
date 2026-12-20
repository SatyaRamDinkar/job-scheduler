package com.ram.scheduler;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe metrics collector for {@link Scheduler} using lock-free
 * {@link LongAdder} and {@link AtomicLong} counters.
 */
public final class SchedulerMetrics {
    private final LongAdder submitted = new LongAdder();
    private final LongAdder succeeded = new LongAdder();
    private final LongAdder failed = new LongAdder();
    private final LongAdder cancelled = new LongAdder();
    private final LongAdder retried = new LongAdder();
    private final AtomicLong activeCount = new AtomicLong(0);
    private final LongAdder totalExecutionNanos = new LongAdder();
    private final LongAdder completedExecutions = new LongAdder();
    private final AtomicLong maxExecutionNanos = new AtomicLong(0);

    void recordSubmitted() {
        submitted.increment();
    }

    void recordStarted() {
        activeCount.incrementAndGet();
    }

    void recordFinishedExecution(long durationNanos) {
        activeCount.decrementAndGet();
        totalExecutionNanos.add(durationNanos);
        completedExecutions.increment();
        maxExecutionNanos.accumulateAndGet(durationNanos, Math::max);
    }

    void recordRetry() {
        retried.increment();
    }

    void recordSucceeded() {
        succeeded.increment();
    }

    void recordFailed() {
        failed.increment();
    }

    void recordCancelled() {
        cancelled.increment();
    }

    /**
     * Returns total number of submitted jobs.
     *
     * @return submitted count
     */
    public long getSubmittedCount() {
        return submitted.sum();
    }

    /**
     * Returns total number of jobs that completed with {@link JobStatus#SUCCESS}.
     *
     * @return succeeded count
     */
    public long getSucceededCount() {
        return succeeded.sum();
    }

    /**
     * Returns total number of jobs that completed with {@link JobStatus#FAILED}.
     *
     * @return failed count
     */
    public long getFailedCount() {
        return failed.sum();
    }

    /**
     * Returns total number of jobs that completed with {@link JobStatus#CANCELLED}.
     *
     * @return cancelled count
     */
    public long getCancelledCount() {
        return cancelled.sum();
    }

    /**
     * Returns total number of retry attempts triggered across all jobs.
     *
     * @return retried count
     */
    public long getRetriedCount() {
        return retried.sum();
    }

    /**
     * Returns the current number of jobs actively executing on worker threads.
     *
     * @return active job count
     */
    public long getActiveCount() {
        return activeCount.get();
    }

    /**
     * Returns the average execution latency in milliseconds across completed job runs.
     *
     * @return average latency in milliseconds, or {@code 0.0} if none completed
     */
    public double getAverageLatencyMillis() {
        long count = completedExecutions.sum();
        if (count == 0) {
            return 0.0;
        }
        return (totalExecutionNanos.sum() / 1_000_000.0) / count;
    }

    /**
     * Returns the maximum observed execution latency in milliseconds across completed job runs.
     *
     * @return max latency in milliseconds
     */
    public double getMaxLatencyMillis() {
        return maxExecutionNanos.get() / 1_000_000.0;
    }
}
