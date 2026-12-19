# Concurrent Job Scheduler (`job-scheduler`)

A priority-based, multithreaded job scheduler in Java 17 using only the JDK (zero external runtime dependencies, JUnit 5 for tests).

## Features

- **Dispatch Modes (`DispatchMode`)**:
  - `STRICT_PRIORITY`: Single `PriorityBlockingQueue` with strict priority + FIFO tie-breaking and optional priority aging (`Scheduler(poolSize, agingInterval)`).
  - `MULTI_QUEUE`: Relaxed `MultiQueue` using power-of-two-choices across sharded priority queues to reduce head-of-queue lock contention.
  - `WORK_STEALING`: `ForkJoinPool` backend for CPU-bound DAG workloads.
- **Timer-Driven Retries with Exponential Backoff & Jitter**: Configurable `RetryPolicy` (`maxAttempts`, `initialDelay`, `backoffMultiplier`, `maxDelay`, `jitterFactor`). Backoff delays are scheduled via `ScheduledExecutorService` so worker threads are never blocked by `Thread.sleep()`.
- **Job Dependencies & Incremental Cycle Detection**: `DependencyGraph` tracks dependencies, rejects cycles using incremental reachability checks (plus full Kahn's topological sort), cascades cancellations, and supports automatic pruning (`autoPrune = true`).
- **Cron & Recurring Jobs**: `CronExpression` (5-field `java.time` parser supporting `*`, ranges, steps, lists) with `scheduleCron`, `scheduleAtFixedRate`, and `scheduleWithFixedDelay`.
- **Cancellation & Timeouts**: `cancelJob(String)` interrupts in-flight workers and cancels downstream dependents; per-job `Duration timeout` interrupts slow attempts with `TimeoutException`.
- **Observability & Listeners**: `SchedulerMetrics` tracks submitted, succeeded, failed, cancelled, retried, active counts, and average execution latency using `LongAdder` and `AtomicLong`; `JobListener` provides lifecycle hooks.
- **Dead-Letter Queue (DLQ) & Memory Pruning**: `DeadLetterQueue` captures permanently failed jobs for inspection or `replayDeadLetter(jobId)`; `DependencyGraph.pruneCompleted(jobId)` evicts terminal nodes to bound memory.
- **Clean Shutdown**: `shutdown()` drains queued work; `shutdownNow()` halts active workers and cancels pending/queued futures so callers never hang.

## Concurrency Design

- **`PriorityBlockingQueue` + `AtomicLong`**: Lock-free sequence numbers break priority ties in FIFO order.
- **`synchronized` `DependencyGraph`**: Ensures atomic cycle detection, edge updates, and state transitions across concurrent submissions and completions.
- **`ConcurrentHashMap`**: Used for `pendingJobs` and `activeJobs` to allow lock-free lookups and removals by worker threads.
- **`volatile boolean shutdown`**: Provides visibility of shutdown state across threads without locking on every `submit()`.

## Build, Test & Run Demo

```bash
mvn test
mvn compile
java -cp target/classes com.ram.scheduler.Main
```

## Quick Example

```java
try (Scheduler scheduler = new Scheduler(4)) {
    RetryPolicy retry = new RetryPolicy(3, Duration.ofMillis(50), 2.0, Duration.ofSeconds(1));

    Job<String> fetch = new Job<>("fetch", 10, () -> "data", retry, List.of(), Duration.ofSeconds(5));
    Job<String> process = new Job<>("process", 5, () -> "processed", RetryPolicy.noRetry(), List.of("fetch"));

    Future<JobResult<String>> f1 = scheduler.submit(fetch);
    Future<JobResult<String>> f2 = scheduler.submit(process);

    System.out.println(f2.get().getStatus()); // SUCCESS
}
```
