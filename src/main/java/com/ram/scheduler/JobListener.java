package com.ram.scheduler;

/**
 * Lifecycle listener for {@link Scheduler} job events.
 * All methods have default no-op implementations; exceptions thrown by listeners
 * are caught by the scheduler so worker threads are never disrupted.
 */
public interface JobListener {

    /**
     * Called when a job is submitted to the scheduler.
     *
     * @param jobId the job ID
     */
    default void onSubmitted(String jobId) {
    }

    /**
     * Called when a job attempt begins executing on a worker thread.
     *
     * @param jobId   the job ID
     * @param attempt 1-based attempt number
     */
    default void onStarted(String jobId, int attempt) {
    }

    /**
     * Called when a job attempt fails and a retry is scheduled.
     *
     * @param jobId       the job ID
     * @param attempt     the attempt that just failed
     * @param delayMillis backoff delay before the next attempt
     * @param error       the exception thrown
     */
    default void onRetry(String jobId, int attempt, long delayMillis, Throwable error) {
    }

    /**
     * Called when a job completes with {@link JobStatus#SUCCESS}.
     *
     * @param jobId  the job ID
     * @param result the job result
     */
    default void onSucceeded(String jobId, JobResult<?> result) {
    }

    /**
     * Called when a job completes with {@link JobStatus#FAILED}.
     *
     * @param jobId  the job ID
     * @param result the job result
     */
    default void onFailed(String jobId, JobResult<?> result) {
    }

    /**
     * Called when a job completes with {@link JobStatus#CANCELLED}.
     *
     * @param jobId the job ID
     */
    default void onCancelled(String jobId) {
    }
}
