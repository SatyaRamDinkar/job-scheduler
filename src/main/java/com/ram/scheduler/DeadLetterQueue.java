package com.ram.scheduler;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Thread-safe Dead-Letter Queue (DLQ) that retains permanently failed jobs
 * up to a configurable maximum capacity for inspection or replay.
 */
public final class DeadLetterQueue {
    private final int maxCapacity;
    private final ConcurrentLinkedDeque<DeadLetterEntry<?>> entries = new ConcurrentLinkedDeque<>();

    /**
     * Creates a DLQ with the given maximum capacity.
     *
     * @param maxCapacity maximum number of entries to retain (must be &gt;= 1)
     */
    public DeadLetterQueue(int maxCapacity) {
        if (maxCapacity < 1) {
            throw new IllegalArgumentException("maxCapacity must be >= 1");
        }
        this.maxCapacity = maxCapacity;
    }

    /**
     * Records a permanently failed job, evicting the oldest entry if capacity is exceeded.
     *
     * @param job    the failed job
     * @param result the terminal {@link JobResult}
     * @param <T>    the job's output type
     */
    public <T> void record(Job<T> job, JobResult<T> result) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(result, "result must not be null");
        entries.addLast(new DeadLetterEntry<>(job, result, Instant.now()));
        while (entries.size() > maxCapacity) {
            entries.pollFirst();
        }
    }

    /**
     * Returns a snapshot of all current dead-letter entries.
     *
     * @return immutable list of entries
     */
    public List<DeadLetterEntry<?>> getEntries() {
        return List.copyOf(entries);
    }

    /**
     * Removes and returns the dead-letter entry for {@code jobId}, if present.
     *
     * @param jobId the job ID to remove
     * @return an {@link Optional} containing the removed entry, or empty if not found
     */
    public Optional<DeadLetterEntry<?>> remove(String jobId) {
        for (DeadLetterEntry<?> entry : entries) {
            if (entry.getJob().getId().equals(jobId) && entries.remove(entry)) {
                return Optional.of(entry);
            }
        }
        return Optional.empty();
    }

    /**
     * Returns the current number of entries in the DLQ.
     *
     * @return entry count
     */
    public int size() {
        return entries.size();
    }

    /**
     * Immutable record of a failed job in the {@link DeadLetterQueue}.
     *
     * @param <T> the job's output type
     */
    public static final class DeadLetterEntry<T> {
        private final Job<T> job;
        private final JobResult<T> result;
        private final Instant failedAt;

        private DeadLetterEntry(Job<T> job, JobResult<T> result, Instant failedAt) {
            this.job = job;
            this.result = result;
            this.failedAt = failedAt;
        }

        public Job<T> getJob() {
            return job;
        }

        public JobResult<T> getResult() {
            return result;
        }

        public Instant getFailedAt() {
            return failedAt;
        }
    }
}
