package com.ram.scheduler;

/**
 * Execution dispatch strategy for {@link Scheduler}.
 */
public enum DispatchMode {
    /**
     * Single {@link java.util.concurrent.PriorityBlockingQueue} with strict priority ordering.
     */
    STRICT_PRIORITY,

    /**
     * Relaxed {@link MultiQueue} using power-of-two-choices across multiple sharded priority queues
     * to reduce head-of-queue lock contention under high concurrency.
     */
    MULTI_QUEUE,

    /**
     * Work-stealing {@link java.util.concurrent.ForkJoinPool} backend for CPU-bound DAG workloads.
     */
    WORK_STEALING
}
