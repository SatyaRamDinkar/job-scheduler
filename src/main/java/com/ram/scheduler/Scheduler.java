package com.ram.scheduler;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Priority-based, multithreaded job scheduler backed by a {@link PriorityBlockingQueue},
 * a fixed-size {@link ThreadPoolExecutor}, and a {@link DependencyGraph}.
 */
public class Scheduler implements AutoCloseable {
    private final ExecutorService executor;
    private final ScheduledExecutorService scheduledExecutor;
    private final AtomicLong sequenceGenerator = new AtomicLong(0);
    private final DependencyGraph dependencyGraph = new DependencyGraph();
    private final SchedulerMetrics metrics = new SchedulerMetrics();
    private final DeadLetterQueue deadLetterQueue = new DeadLetterQueue(1000);
    // CopyOnWriteArrayList allows safe concurrent iteration by worker threads while listeners are registered.
    private final CopyOnWriteArrayList<JobListener> listeners = new CopyOnWriteArrayList<>();
    private final long agingIntervalNanos;
    private final boolean autoPrune;
    // ConcurrentHashMap allows lock-free lookups/removals of pending dependent jobs across worker threads.
    private final ConcurrentHashMap<String, PendingJob<?>> pendingJobs = new ConcurrentHashMap<>();
    // ConcurrentHashMap tracks submitted/running jobs so cancelJob() can interrupt in-flight workers.
    private final ConcurrentHashMap<String, ActiveJob<?>> activeJobs = new ConcurrentHashMap<>();
    // volatile ensures visibility of shutdown state across threads without locking on every submit.
    private volatile boolean shutdown = false;

    /**
     * Creates a scheduler with a fixed thread pool of the given size and strict priority ordering.
     *
     * @param poolSize number of worker threads (must be &gt;= 1)
     */
    public Scheduler(int poolSize) {
        this(poolSize, null, DispatchMode.STRICT_PRIORITY, false);
    }

    /**
     * Creates a scheduler with a fixed thread pool and optional priority aging to prevent starvation.
     *
     * @param poolSize      number of worker threads (must be &gt;= 1)
     * @param agingInterval optional interval after which a waiting job's effective priority
     *                      increases by 1 (null disables aging)
     */
    public Scheduler(int poolSize, Duration agingInterval) {
        this(poolSize, agingInterval, DispatchMode.STRICT_PRIORITY, false);
    }

    /**
     * Creates a scheduler with full control over dispatch strategy, priority aging, and auto-pruning.
     *
     * @param poolSize      number of worker threads (must be &gt;= 1)
     * @param agingInterval optional aging interval (null disables aging)
     * @param dispatchMode  queue/executor dispatch strategy
     * @param autoPrune     if {@code true}, automatically prunes completed jobs from {@link DependencyGraph}
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public Scheduler(int poolSize, Duration agingInterval, DispatchMode dispatchMode, boolean autoPrune) {
        if (poolSize < 1) {
            throw new IllegalArgumentException("poolSize must be >= 1");
        }
        if (agingInterval != null && (agingInterval.isNegative() || agingInterval.isZero())) {
            throw new IllegalArgumentException("agingInterval must be positive");
        }
        Objects.requireNonNull(dispatchMode, "dispatchMode must not be null");
        this.agingIntervalNanos = agingInterval != null ? agingInterval.toNanos() : 0L;
        this.autoPrune = autoPrune;

        if (dispatchMode == DispatchMode.WORK_STEALING) {
            this.executor = new ForkJoinPool(poolSize);
        } else {
            BlockingQueue<Runnable> queue = (dispatchMode == DispatchMode.MULTI_QUEUE)
                    ? (BlockingQueue) new MultiQueue<PrioritizedTask>(Math.max(2, poolSize))
                    : new PriorityBlockingQueue<>();
            this.executor = new ThreadPoolExecutor(
                    poolSize,
                    poolSize,
                    0L,
                    TimeUnit.MILLISECONDS,
                    queue
            );
        }
        this.scheduledExecutor = Executors.newSingleThreadScheduledExecutor();
    }

    /**
     * Submits a job for asynchronous execution and returns a {@link Future}
     * yielding its {@link JobResult}.
     *
     * @param job the job to execute
     * @param <T> the job's output type
     * @return a future representing the pending {@link JobResult}
     */
    public <T> Future<JobResult<T>> submit(Job<T> job) {
        Objects.requireNonNull(job, "job must not be null");
        if (shutdown) {
            throw new IllegalStateException("Scheduler has been shut down");
        }

        CompletableFuture<JobResult<T>> future = new CompletableFuture<>();
        dependencyGraph.addJob(job.getId(), job.getDependencyIds());
        metrics.recordSubmitted();
        notifySubmitted(job.getId());

        if (dependencyGraph.hasFailedDependency(job.getId())) {
            dependencyGraph.markCancelled(job.getId());
            if (future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
                notifyCancelled(job.getId());
            }
            return future;
        }

        if (dependencyGraph.isReady(job.getId())) {
            ActiveJob<T> active = new ActiveJob<>(future);
            activeJobs.put(job.getId(), active);
            enqueueJob(job, future, active);
        } else {
            ActiveJob<T> active = new ActiveJob<>(future);
            activeJobs.put(job.getId(), active);
            pendingJobs.put(job.getId(), new PendingJob<>(job, future, active));
        }
        return future;
    }

    /**
     * Cancels a pending or currently running job by ID, interrupts its worker thread
     * if running, updates {@link DependencyGraph}, and cancels all downstream dependents.
     *
     * @param jobId the ID of the job to cancel
     * @return {@code true} if the job was found and cancelled, {@code false} otherwise
     */
    public boolean cancelJob(String jobId) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        PendingJob<?> pending = pendingJobs.remove(jobId);
        ActiveJob<?> active = activeJobs.remove(jobId);
        if (pending == null && active == null) {
            return false;
        }
        if (active != null) {
            active.cancelled.set(true);
            Thread worker = active.runningThread.get();
            if (worker != null) {
                worker.interrupt();
            }
            if (active.future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
            }
        } else {
            if (pending.future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
            }
        }
        onJobCancelled(jobId);
        return true;
    }

    private <T> void enqueueJob(Job<T> job, CompletableFuture<JobResult<T>> future) {
        enqueueJob(job, future, new ActiveJob<>(future));
    }

    private <T> void enqueueJob(Job<T> job, CompletableFuture<JobResult<T>> future, ActiveJob<T> active) {
        enqueueAttempt(job, future, active, 1, System.nanoTime());
    }

    private <T> void enqueueAttempt(
            Job<T> job,
            CompletableFuture<JobResult<T>> future,
            ActiveJob<T> active,
            int attempt,
            long submittedNanos) {
        long seq = sequenceGenerator.getAndIncrement();
        try {
            executor.execute(new PrioritizedTask(job.getPriority(), seq, submittedNanos, agingIntervalNanos, () -> {
                RetryPolicy policy = job.getRetryPolicy();
                int maxAttempts = policy.getMaxAttempts();
                long startNanos = System.nanoTime();
                metrics.recordStarted();

                try {
                    if (active.cancelled.get() || Thread.currentThread().isInterrupted() || future.isCancelled()) {
                        activeJobs.remove(job.getId());
                        if (future.complete(JobResult.cancelled(attempt - 1))) {
                            metrics.recordCancelled();
                            notifyCancelled(job.getId());
                        }
                        onJobCancelled(job.getId());
                        return;
                    }

                    notifyStarted(job.getId(), attempt);
                    AtomicBoolean timedOut = new AtomicBoolean(false);
                    ScheduledFuture<?> timeoutTask = null;
                    active.runningThread.set(Thread.currentThread());
                    if (job.getTimeout().isPresent() && !shutdown) {
                        Duration timeout = job.getTimeout().get();
                        Thread worker = Thread.currentThread();
                        timeoutTask = scheduledExecutor.schedule(() -> {
                            timedOut.set(true);
                            worker.interrupt();
                        }, timeout.toMillis(), TimeUnit.MILLISECONDS);
                    }

                    try {
                        T result = job.getTask().call();
                        activeJobs.remove(job.getId());
                        JobResult<T> jobResult = JobResult.success(result, attempt);
                        metrics.recordSucceeded();
                        notifySucceeded(job.getId(), jobResult);
                        onJobSucceeded(job.getId());
                        future.complete(jobResult);
                    } catch (Throwable t) {
                        Throwable error;
                        if (timedOut.get()) {
                            Thread.interrupted(); // clear interrupt flag triggered by timeout
                            error = new TimeoutException("Job " + job.getId() + " timed out after " + job.getTimeout().get());
                        } else if (active.cancelled.get() || future.isCancelled()) {
                            activeJobs.remove(job.getId());
                            if (future.complete(JobResult.cancelled(attempt))) {
                                metrics.recordCancelled();
                                notifyCancelled(job.getId());
                            }
                            onJobCancelled(job.getId());
                            return;
                        } else {
                            error = t;
                        }

                        if (attempt < maxAttempts) {
                            metrics.recordRetry();
                            long delayMillis = policy.computeDelayMillis(attempt);
                            notifyRetry(job.getId(), attempt, delayMillis, error);
                            if (delayMillis <= 0L) {
                                enqueueAttempt(job, future, active, attempt + 1, submittedNanos);
                            } else if (!shutdown && !active.cancelled.get()) {
                                // Timer-driven retry: free the worker thread during backoff.
                                scheduledExecutor.schedule(() -> {
                                    if (!shutdown && !active.cancelled.get() && !future.isCancelled()) {
                                        enqueueAttempt(job, future, active, attempt + 1, submittedNanos);
                                    } else {
                                        activeJobs.remove(job.getId());
                                        if (future.complete(JobResult.cancelled(attempt))) {
                                            metrics.recordCancelled();
                                            notifyCancelled(job.getId());
                                        }
                                        onJobCancelled(job.getId());
                                    }
                                }, delayMillis, TimeUnit.MILLISECONDS);
                            } else {
                                activeJobs.remove(job.getId());
                                if (future.complete(JobResult.cancelled(attempt))) {
                                    metrics.recordCancelled();
                                    notifyCancelled(job.getId());
                                }
                                onJobCancelled(job.getId());
                            }
                        } else {
                            activeJobs.remove(job.getId());
                            JobResult<T> failedResult = JobResult.failed(error, maxAttempts);
                            if (future.complete(failedResult)) {
                                metrics.recordFailed();
                                deadLetterQueue.record(job, failedResult);
                                notifyFailed(job.getId(), failedResult);
                            }
                            onJobFailed(job.getId());
                        }
                    } finally {
                        active.runningThread.set(null);
                        if (timeoutTask != null) {
                            timeoutTask.cancel(false);
                        }
                    }
                } finally {
                    metrics.recordFinishedExecution(System.nanoTime() - startNanos);
                }
            }));
        } catch (RejectedExecutionException rejected) {
            activeJobs.remove(job.getId());
            if (future.complete(JobResult.cancelled(attempt - 1))) {
                metrics.recordCancelled();
            }
            onJobCancelled(job.getId());
        }
    }

    private void onJobSucceeded(String jobId) {
        List<String> readyIds = dependencyGraph.markSucceeded(jobId);
        for (String readyId : readyIds) {
            PendingJob<?> pending = pendingJobs.remove(readyId);
            if (pending != null) {
                enqueuePending(pending);
            }
        }
        if (autoPrune) {
            dependencyGraph.pruneCompleted(jobId);
        }
    }

    private void onJobFailed(String jobId) {
        List<String> cancelledIds = dependencyGraph.markFailed(jobId);
        cancelPendingDependents(cancelledIds);
        if (autoPrune) {
            for (String id : cancelledIds) {
                dependencyGraph.pruneCompleted(id);
            }
            dependencyGraph.pruneCompleted(jobId);
        }
    }

    private void onJobCancelled(String jobId) {
        List<String> cancelledIds = dependencyGraph.markCancelled(jobId);
        cancelPendingDependents(cancelledIds);
        if (autoPrune) {
            for (String id : cancelledIds) {
                dependencyGraph.pruneCompleted(id);
            }
            dependencyGraph.pruneCompleted(jobId);
        }
    }

    private void cancelPendingDependents(List<String> cancelledIds) {
        for (String id : cancelledIds) {
            activeJobs.remove(id);
            PendingJob<?> pending = pendingJobs.remove(id);
            if (pending != null && pending.future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
            }
        }
    }

    private <T> void enqueuePending(PendingJob<T> pending) {
        enqueueJob(pending.job, pending.future, pending.active);
    }

    private static final class PendingJob<T> {
        private final Job<T> job;
        private final CompletableFuture<JobResult<T>> future;
        private final ActiveJob<T> active;

        private PendingJob(Job<T> job, CompletableFuture<JobResult<T>> future, ActiveJob<T> active) {
            this.job = job;
            this.future = future;
            this.active = active;
        }
    }

    private static final class ActiveJob<T> {
        private final CompletableFuture<JobResult<T>> future;
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final AtomicReference<Thread> runningThread = new AtomicReference<>();

        private ActiveJob(CompletableFuture<JobResult<T>> future) {
            this.future = future;
        }
    }

    /**
     * Schedules a recurring job to run at a fixed rate, dispatching each execution
     * to the priority worker pool.
     *
     * @param job          the job to execute periodically
     * @param initialDelay time to delay first execution
     * @param period       period between successive executions
     * @param unit         time unit of {@code initialDelay} and {@code period}
     * @param <T>          the job's output type
     * @return a {@link ScheduledFuture} representing pending completion of the recurring task
     */
    public <T> ScheduledFuture<?> scheduleAtFixedRate(Job<T> job, long initialDelay, long period, TimeUnit unit) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(unit, "unit must not be null");
        if (shutdown) {
            throw new IllegalStateException("Scheduler has been shut down");
        }
        return scheduledExecutor.scheduleAtFixedRate(() -> {
            if (!shutdown) {
                enqueueJob(job, new CompletableFuture<>());
            }
        }, initialDelay, period, unit);
    }

    /**
     * Schedules a recurring job to run with a fixed delay between the termination
     * of one dispatch and the commencement of the next.
     *
     * @param job          the job to execute periodically
     * @param initialDelay time to delay first execution
     * @param delay        delay between the termination of one execution and the next
     * @param unit         time unit of {@code initialDelay} and {@code delay}
     * @param <T>          the job's output type
     * @return a {@link ScheduledFuture} representing pending completion of the recurring task
     */
    public <T> ScheduledFuture<?> scheduleWithFixedDelay(Job<T> job, long initialDelay, long delay, TimeUnit unit) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(unit, "unit must not be null");
        if (shutdown) {
            throw new IllegalStateException("Scheduler has been shut down");
        }
        return scheduledExecutor.scheduleWithFixedDelay(() -> {
            if (!shutdown) {
                enqueueJob(job, new CompletableFuture<>());
            }
        }, initialDelay, delay, unit);
    }

    /**
     * Schedules a recurring job according to a {@link CronExpression}, dynamically
     * computing each next firing time and dispatching executions to the priority worker pool.
     *
     * @param job  the job to execute on the cron schedule
     * @param cron the parsed cron expression
     * @param <T>  the job's output type
     * @return a {@link Future} that can be cancelled to stop future cron executions
     */
    public <T> Future<Void> scheduleCron(Job<T> job, CronExpression cron) {
        Objects.requireNonNull(job, "job must not be null");
        Objects.requireNonNull(cron, "cron must not be null");
        if (shutdown) {
            throw new IllegalStateException("Scheduler has been shut down");
        }

        AtomicBoolean cancelled = new AtomicBoolean(false);
        AtomicReference<ScheduledFuture<?>> currentSchedule = new AtomicReference<>();
        CompletableFuture<Void> handle = new CompletableFuture<>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                cancelled.set(true);
                ScheduledFuture<?> sf = currentSchedule.get();
                if (sf != null) {
                    sf.cancel(mayInterruptIfRunning);
                }
                return super.cancel(mayInterruptIfRunning);
            }
        };

        scheduleNextCron(job, cron, cancelled, currentSchedule, handle);
        return handle;
    }

    private <T> void scheduleNextCron(
            Job<T> job,
            CronExpression cron,
            AtomicBoolean cancelled,
            AtomicReference<ScheduledFuture<?>> currentSchedule,
            CompletableFuture<Void> handle) {
        if (shutdown || cancelled.get() || handle.isCancelled()) {
            return;
        }
        ZonedDateTime now = ZonedDateTime.now();
        ZonedDateTime next = cron.nextExecution(now);
        long delayMillis = Math.max(0L, Duration.between(now, next).toMillis());

        ScheduledFuture<?> sf = scheduledExecutor.schedule(() -> {
            if (shutdown || cancelled.get() || handle.isCancelled()) {
                return;
            }
            enqueueJob(job, new CompletableFuture<>());
            scheduleNextCron(job, cron, cancelled, currentSchedule, handle);
        }, delayMillis, TimeUnit.MILLISECONDS);

        currentSchedule.set(sf);
    }

    /**
     * Registers a {@link JobListener} to receive lifecycle events.
     *
     * @param listener the listener to add
     */
    public void addListener(JobListener listener) {
        Objects.requireNonNull(listener, "listener must not be null");
        listeners.add(listener);
    }

    /**
     * Returns the {@link DeadLetterQueue} holding permanently failed jobs.
     *
     * @return dead-letter queue
     */
    public DeadLetterQueue getDeadLetterQueue() {
        return deadLetterQueue;
    }

    /**
     * Replays a failed job from the {@link DeadLetterQueue} by removing it from the DLQ,
     * pruning its old terminal state from {@link DependencyGraph}, and re-submitting it.
     *
     * @param jobId the failed job ID to replay
     * @return a {@link Future} for the replayed execution
     * @throws IllegalArgumentException if {@code jobId} is not in the DLQ
     */
    public Future<? extends JobResult<?>> replayDeadLetter(String jobId) {
        DeadLetterQueue.DeadLetterEntry<?> entry = deadLetterQueue.remove(jobId)
                .orElseThrow(() -> new IllegalArgumentException("Job not found in DeadLetterQueue: " + jobId));
        dependencyGraph.pruneCompleted(jobId);
        return submit(entry.getJob());
    }

    private void notifySubmitted(String jobId) {
        for (JobListener l : listeners) {
            try { l.onSubmitted(jobId); } catch (Throwable ignored) {}
        }
    }

    private void notifyStarted(String jobId, int attempt) {
        for (JobListener l : listeners) {
            try { l.onStarted(jobId, attempt); } catch (Throwable ignored) {}
        }
    }

    private void notifyRetry(String jobId, int attempt, long delayMillis, Throwable error) {
        for (JobListener l : listeners) {
            try { l.onRetry(jobId, attempt, delayMillis, error); } catch (Throwable ignored) {}
        }
    }

    private void notifySucceeded(String jobId, JobResult<?> result) {
        for (JobListener l : listeners) {
            try { l.onSucceeded(jobId, result); } catch (Throwable ignored) {}
        }
    }

    private void notifyFailed(String jobId, JobResult<?> result) {
        for (JobListener l : listeners) {
            try { l.onFailed(jobId, result); } catch (Throwable ignored) {}
        }
    }

    private void notifyCancelled(String jobId) {
        for (JobListener l : listeners) {
            try { l.onCancelled(jobId); } catch (Throwable ignored) {}
        }
    }

    /**
     * Returns the {@link SchedulerMetrics} instance tracking execution counts and latency.
     *
     * @return scheduler metrics
     */
    public SchedulerMetrics getMetrics() {
        return metrics;
    }

    /**
     * Initiates an orderly shutdown in which previously submitted jobs are executed,
     * but no new jobs will be accepted.
     */
    public void shutdown() {
        shutdown = true;
        scheduledExecutor.shutdown();
        executor.shutdown();
    }

    /**
     * Immediately halts all actively executing tasks, cancels all pending and queued jobs
     * so their {@link Future}s complete with {@link JobStatus#CANCELLED}, and shuts down
     * both executors.
     */
    public void shutdownNow() {
        shutdown = true;
        scheduledExecutor.shutdownNow();
        executor.shutdownNow();

        for (String id : pendingJobs.keySet()) {
            PendingJob<?> pending = pendingJobs.remove(id);
            if (pending != null && pending.future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
            }
        }
        for (String id : activeJobs.keySet()) {
            ActiveJob<?> active = activeJobs.remove(id);
            if (active != null && active.future.complete(JobResult.cancelled(0))) {
                metrics.recordCancelled();
            }
        }
    }

    /**
     * Blocks until all jobs have completed execution after a shutdown request,
     * or the timeout occurs, or the current thread is interrupted.
     *
     * @param timeout the maximum time to wait
     * @param unit    the time unit of the timeout argument
     * @return {@code true} if the scheduler terminated, {@code false} if the timeout elapsed
     * @throws InterruptedException if interrupted while waiting
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        long deadline = System.nanoTime() + nanos;
        if (!scheduledExecutor.awaitTermination(nanos, TimeUnit.NANOSECONDS)) {
            return false;
        }
        long remaining = Math.max(0L, deadline - System.nanoTime());
        return executor.awaitTermination(remaining, TimeUnit.NANOSECONDS);
    }

    /**
     * Shuts down the scheduler cleanly and waits briefly for termination.
     */
    @Override
    public void close() {
        shutdown();
        try {
            if (!awaitTermination(5, TimeUnit.SECONDS)) {
                scheduledExecutor.shutdownNow();
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduledExecutor.shutdownNow();
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Comparable wrapper for {@link PriorityBlockingQueue} ordering:
     * higher effective priority first (with optional aging), then FIFO by sequence number.
     */
    private static final class PrioritizedTask implements Runnable, Comparable<PrioritizedTask> {
        private final int basePriority;
        private final long sequenceNumber;
        private final long submittedNanos;
        private final long agingIntervalNanos;
        private final Runnable delegate;

        private PrioritizedTask(
                int basePriority,
                long sequenceNumber,
                long submittedNanos,
                long agingIntervalNanos,
                Runnable delegate) {
            this.basePriority = basePriority;
            this.sequenceNumber = sequenceNumber;
            this.submittedNanos = submittedNanos;
            this.agingIntervalNanos = agingIntervalNanos;
            this.delegate = delegate;
        }

        private long effectivePriority(long nowNanos) {
            if (agingIntervalNanos <= 0L) {
                return basePriority;
            }
            long waitNanos = Math.max(0L, nowNanos - submittedNanos);
            return basePriority + (waitNanos / agingIntervalNanos);
        }

        @Override
        public void run() {
            delegate.run();
        }

        @Override
        public int compareTo(PrioritizedTask other) {
            long now = System.nanoTime();
            int byPriority = Long.compare(other.effectivePriority(now), this.effectivePriority(now));
            if (byPriority != 0) {
                return byPriority;
            }
            return Long.compare(this.sequenceNumber, other.sequenceNumber);
        }
    }
}
