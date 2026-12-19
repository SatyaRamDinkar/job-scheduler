package com.ram.scheduler;

import java.util.Objects;
import java.util.Optional;

/**
 * Immutable result of a {@link Job} execution, containing its final status,
 * optional output value, attempt count, and any terminal failure cause.
 *
 * @param <T> the type of the job's output value
 */
public final class JobResult<T> {
    private final JobStatus status;
    private final T value;
    private final int attemptCount;
    private final Throwable error;

    private JobResult(JobStatus status, T value, int attemptCount, Throwable error) {
        this.status = Objects.requireNonNull(status, "status must not be null");
        if (attemptCount < 0) {
            throw new IllegalArgumentException("attemptCount must be >= 0");
        }
        this.value = value;
        this.attemptCount = attemptCount;
        this.error = error;
    }

    /**
     * Creates a successful job result.
     *
     * @param value        the output value produced by the job
     * @param attemptCount total number of attempts executed
     * @param <T>          output type
     * @return a {@code JobResult} with {@link JobStatus#SUCCESS}
     */
    public static <T> JobResult<T> success(T value, int attemptCount) {
        return new JobResult<>(JobStatus.SUCCESS, value, attemptCount, null);
    }

    /**
     * Creates a failed job result.
     *
     * @param error        the terminal exception thrown by the job
     * @param attemptCount total number of attempts executed
     * @param <T>          output type
     * @return a {@code JobResult} with {@link JobStatus#FAILED}
     */
    public static <T> JobResult<T> failed(Throwable error, int attemptCount) {
        return new JobResult<>(JobStatus.FAILED, null, attemptCount, error);
    }

    /**
     * Creates a cancelled job result.
     *
     * @param attemptCount total number of attempts executed before cancellation
     * @param <T>          output type
     * @return a {@code JobResult} with {@link JobStatus#CANCELLED}
     */
    public static <T> JobResult<T> cancelled(int attemptCount) {
        return new JobResult<>(JobStatus.CANCELLED, null, attemptCount, null);
    }

    /**
     * Returns the final execution status.
     *
     * @return the {@link JobStatus}
     */
    public JobStatus getStatus() {
        return status;
    }

    /**
     * Returns the output value if the job succeeded, or {@code null} otherwise.
     *
     * @return the output value, or {@code null}
     */
    public T getValue() {
        return value;
    }

    /**
     * Returns the number of execution attempts made.
     *
     * @return the attempt count
     */
    public int getAttemptCount() {
        return attemptCount;
    }

    /**
     * Returns the terminal error if the job failed.
     *
     * @return an {@link Optional} containing the error, or empty if none
     */
    public Optional<Throwable> getError() {
        return Optional.ofNullable(error);
    }
}
