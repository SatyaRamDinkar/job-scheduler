# Concurrent Job Scheduler (`job-scheduler`)

[![Java CI](https://github.com/SatyaRamDinkar/job-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/SatyaRamDinkar/job-scheduler/actions/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk)](https://openjdk.org/projects/jdk/17/)
[![Maven](https://img.shields.io/badge/Maven-3.9%2B-blue?logo=apachemaven)](https://maven.apache.org/)
[![Dependencies](https://img.shields.io/badge/Runtime%20Dependencies-JDK%20Only-brightgreen)](#)
[![Tests](https://img.shields.io/badge/Tests-36%20Passing-success)](#testing--verification)

A high-throughput, priority-based, multithreaded job scheduler written in **pure Java 17** with **zero external runtime dependencies** (JUnit 5 for testing only). Designed around peer-reviewed concurrency research, it supports pluggable dispatch strategies, DAG dependency resolution with incremental cycle detection, timer-driven exponential-backoff retries with jitter, 5-field cron scheduling, cooperative cancellation, per-job timeouts, dead-letter queuing, and lock-free observability.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Producer"] -->|submit Job| S["Scheduler"]
    S -->|validate & track| DAG["DependencyGraph (synchronized)"]
    DAG -->|ready| Q{"DispatchMode"}
    Q -->|STRICT_PRIORITY| PBQ["PriorityBlockingQueue + Aging"]
    Q -->|MULTI_QUEUE| MQ["MultiQueue (Sharded + Power-of-Two)"]
    Q -->|WORK_STEALING| FJP["ForkJoinPool"]
    PBQ --> Workers["Worker Pool"]
    MQ --> Workers
    FJP --> Workers
    Workers -->|backoff / timeout / cron| Timer["ScheduledExecutorService"]
    Timer -->|re-enqueue| Q
    Workers -->|terminal failure| DLQ["DeadLetterQueue"]
    Workers -->|events| Hooks["JobListener & SchedulerMetrics"]
```

---

## Research-Backed Design Decisions

| Component | Implementation | Research Basis |
| :--- | :--- | :--- |
| **Incremental Cycle Detection** | `DependencyGraph.hasCycleFrom()` traverses only reachable nodes on `addJob()` instead of re-sorting the entire graph. | B. Haeupler et al. (2011) — *Incremental Cycle Detection, Topological Ordering, and Strong Component Maintenance* |
| **Relaxed Priority Dispatch** | `MultiQueue<E>` shards `PriorityQueue`s with per-shard `ReentrantLock`s, power-of-two-choices polling, and thread-local stickiness to eliminate head-of-queue contention. | H. Rihani et al. (2014); M. Williams et al. (2021/2025) — *Engineering MultiQueues*; H. Sundell (2003) |
| **Work-Stealing Execution** | `DispatchMode.WORK_STEALING` delegates to `ForkJoinPool` for CPU-bound DAG workloads. | U. A. Acar et al. (2013) — *Scheduling Parallel Programs by Work Stealing with Private Deques* |
| **Timer-Driven Retries + Jitter** | Backoff delays are scheduled on `ScheduledExecutorService` so worker threads are never blocked by `Thread.sleep()`. | Jittered exponential backoff reduces retry thundering-herd contention |
| **Starvation Prevention** | Optional priority aging (`Scheduler(poolSize, agingInterval)`) boosts long-waiting jobs' effective priority over time. | Prevents indefinite starvation of low-priority tasks under sustained load |
| **Lock-Free Observability** | `SchedulerMetrics` uses `LongAdder` and `AtomicLong` for zero-lock counters, average latency, and tail latency (`getMaxLatencyMillis()`). | R. Ray (2026) — *Self-stabilising QoS*; minimizes cache-line bouncing across workers |

---

## Core Capabilities

- **3 Dispatch Modes (`DispatchMode`)**: `STRICT_PRIORITY`, `MULTI_QUEUE`, and `WORK_STEALING`.
- **DAG Dependencies & Auto-Pruning**: `DependencyGraph` enforces execution order, cascades `CANCELLED` status when a parent fails/cancels, and supports `autoPrune` to bound memory.
- **5-Field Cron Parser (`CronExpression`)**: Pure `java.time` parser supporting `*`, ranges (`1-5`), steps (`*/15`), lists (`9,12`), month rollovers, and leap years.
- **Cancellation & Timeouts**: `cancelJob(String)` interrupts in-flight workers and cancels downstream dependents; per-job `Duration timeout` enforces `TimeoutException`.
- **Dead-Letter Queue (`DeadLetterQueue`)**: Captures permanently failed jobs for inspection and `replayDeadLetter(String)`.
- **Clean Shutdown**: `shutdown()` drains queued work; `shutdownNow()` halts active workers and completes pending futures with `JobStatus.CANCELLED` so callers never hang.

---

## Quick Start

```java
import com.ram.scheduler.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Future;

try (Scheduler scheduler = new Scheduler(4, Duration.ofMillis(100), DispatchMode.STRICT_PRIORITY, true)) {
    RetryPolicy retry = new RetryPolicy(3, Duration.ofMillis(50), 2.0, Duration.ofSeconds(1), 0.2);

    Job<String> fetch = new Job<>("fetch", 10, () -> "raw-data", retry, List.of(), Duration.ofSeconds(5));
    Job<String> process = new Job<>("process", 5, () -> "clean-data", RetryPolicy.noRetry(), List.of("fetch"));

    Future<JobResult<String>> f1 = scheduler.submit(fetch);
    Future<JobResult<String>> f2 = scheduler.submit(process);

    System.out.println("Result: " + f2.get().getStatus()); // SUCCESS
    System.out.println("Succeeded: " + scheduler.getMetrics().getSucceededCount());
}
```

---

## Build, Test & Run Local Demo

```bash
# Run all 36 JUnit 5 tests (including 500-job concurrency stress test)
mvn clean test

# Compile and run the local console demo
mvn compile
java -cp target/classes com.ram.scheduler.Main
```

### Interactive Website (Localhost & GitHub Pages)
Serve the interactive **Job Scheduler Simulator & Architecture Dashboard** locally and open [http://localhost:8000](http://localhost:8000):

```bash
python -m http.server 8000 --directory docs
```

Or enable **GitHub Pages** on `/docs` in your repository settings.
