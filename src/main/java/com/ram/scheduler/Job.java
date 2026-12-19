package com.ram.scheduler;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;

/**
 * Immutable definition of a unit of work to be executed by {@link Scheduler}.
 *
 * @param <T> the result type produced by the job's {@link Callable}
 */
public final class Job<T> {
    private final String id;
    private final int priority;
    private final Callable<T> task;
    private final RetryPolicy retryPolicy;
    private final List<String> dependencyIds;
    private final Duration timeout;

    /**
     * Creates a new job with all fields specified.
     *
     * @param id            unique job identifier
     * @param priority      job priority (higher value = higher priority)
     * @param task          callable task to execute
     * @param retryPolicy   retry configuration (defaults to {@link RetryPolicy#noRetry()} if null)
     * @param dependencyIds IDs of jobs that must succeed before this job runs
     * @param timeout       optional per-attempt execution timeout (null means no timeout)
     */
    public Job(String id, int priority, Callable<T> task, RetryPolicy retryPolicy,
               List<String> dependencyIds, Duration timeout) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("id must not be null or blank");
        }
        if (timeout != null && (timeout.isNegative() || timeout.isZero())) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        this.id = id;
        this.priority = priority;
        this.task = Objects.requireNonNull(task, "task must not be null");
        this.retryPolicy = retryPolicy != null ? retryPolicy : RetryPolicy.noRetry();
        this.dependencyIds = dependencyIds != null ? List.copyOf(dependencyIds) : List.of();
        this.timeout = timeout;
    }

    /**
     * Creates a new job with no timeout.
     *
     * @param id            unique job identifier
     * @param priority      job priority (higher value = higher priority)
     * @param task          callable task to execute
     * @param retryPolicy   retry configuration (defaults to {@link RetryPolicy#noRetry()} if null)
     * @param dependencyIds IDs of jobs that must succeed before this job runs
     */
    public Job(String id, int priority, Callable<T> task, RetryPolicy retryPolicy, List<String> dependencyIds) {
        this(id, priority, task, retryPolicy, dependencyIds, null);
    }

    /**
     * Creates a job with no retries and no dependencies.
     *
     * @param id       unique job identifier
     * @param priority job priority (higher value = higher priority)
     * @param task     callable task to execute
     */
    public Job(String id, int priority, Callable<T> task) {
        this(id, priority, task, RetryPolicy.noRetry(), List.of());
    }

    /**
     * Returns the unique job identifier.
     *
     * @return job ID
     */
    public String getId() {
        return id;
    }

    /**
     * Returns the job priority (higher value means higher priority).
     *
     * @return priority
     */
    public int getPriority() {
        return priority;
    }

    /**
     * Returns the callable task.
     *
     * @return task
     */
    public Callable<T> getTask() {
        return task;
    }

    /**
     * Returns the retry policy for this job.
     *
     * @return retry policy
     */
    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }

    /**
     * Returns an unmodifiable list of dependency job IDs.
     *
     * @return dependency job IDs
     */
    public List<String> getDependencyIds() {
        return dependencyIds;
    }

    /**
     * Returns the optional per-attempt execution timeout.
     *
     * @return an {@link Optional} containing the timeout, or empty if none
     */
    public Optional<Duration> getTimeout() {
        return Optional.ofNullable(timeout);
    }
}
