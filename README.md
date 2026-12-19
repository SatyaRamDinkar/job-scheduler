# Concurrent Job Scheduler (`job-scheduler`)

![Java](https://img.shields.io/badge/Java-17-orange)
![Build](https://img.shields.io/badge/Maven-3.9%2B-blue)
![Dependencies](https://img.shields.io/badge/Runtime%20Dependencies-JDK%20Only-brightgreen)
![Tests](https://img.shields.io/badge/Tests-35%20Passing-success)

A priority-based, multithreaded job scheduler in **Java 17** built with **zero external runtime dependencies** (JDK only, JUnit 5 for tests).

---

## Key Features

| Feature | Description |
| :--- | :--- |
| **Dispatch Modes (`DispatchMode`)** | `STRICT_PRIORITY` (`PriorityBlockingQueue` + optional priority aging), `MULTI_QUEUE` (power-of-two-choices sharded queues), and `WORK_STEALING` (`ForkJoinPool`). |
| **Timer-Driven Retries** | `RetryPolicy` with exponential backoff and configurable `jitterFactor`, scheduled via `ScheduledExecutorService` so worker threads never block on `Thread.sleep()`. |
| **DAG Dependencies & Cycle Detection** | `DependencyGraph` with incremental reachability cycle detection, Kahn's topological sort, cascading failure cancellation, and optional `autoPrune`. |
| **Cron & Recurring Jobs** | `CronExpression` (5-field `java.time` parser supporting `*`, ranges, steps, lists) with `scheduleCron`, `scheduleAtFixedRate`, and `scheduleWithFixedDelay`. |
| **Cancellation & Timeouts** | `cancelJob(String)` interrupts in-flight workers and cancels downstream dependents; per-job `Duration timeout` enforces `TimeoutException`. |
| **Observability & DLQ** | `SchedulerMetrics` (`LongAdder` / `AtomicLong`), exception-isolated `JobListener` hooks, and `DeadLetterQueue` with `replayDeadLetter(jobId)`. |
| **Clean Shutdown** | `shutdown()` drains queued work; `shutdownNow()` halts active workers and completes pending futures with `JobStatus.CANCELLED`. |

---

## Concurrency Design

- **`PriorityBlockingQueue` / `MultiQueue` + `AtomicLong`**: Lock-free sequence numbers break priority ties in FIFO order; `MultiQueue` reduces head-of-queue lock contention under high concurrency.
- **`synchronized` `DependencyGraph`**: Guarantees atomic incremental cycle checks, edge updates, and state transitions across concurrent submissions and completions.
- **`ConcurrentHashMap`**: Used for `pendingJobs` and `activeJobs` to allow lock-free lookups and removals by worker threads.
- **`volatile boolean shutdown`**: Provides visibility of shutdown state across threads without locking on every `submit()`.

---

## Build, Test & Run Local Demo

```bash
# Run all 35 JUnit 5 tests
mvn test

# Compile and run the local console demo
mvn compile
java -cp target/classes com.ram.scheduler.Main
```

---

## Quick Example

```java
try (Scheduler scheduler = new Scheduler(4, Duration.ofMillis(100), DispatchMode.STRICT_PRIORITY, true)) {
    RetryPolicy retry = new RetryPolicy(3, Duration.ofMillis(50), 2.0, Duration.ofSeconds(1), 0.2);

    Job<String> fetch = new Job<>("fetch", 10, () -> "data", retry, List.of(), Duration.ofSeconds(5));
    Job<String> process = new Job<>("process", 5, () -> "processed", RetryPolicy.noRetry(), List.of("fetch"));

    Future<JobResult<String>> f1 = scheduler.submit(fetch);
    Future<JobResult<String>> f2 = scheduler.submit(process);

    System.out.println(f2.get().getStatus()); // SUCCESS
}
```
