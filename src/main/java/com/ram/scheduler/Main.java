package com.ram.scheduler;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Interactive demo runner showcasing priorities, DAG dependencies, retries,
 * timeouts, recurring jobs, listeners, and metrics.
 */
public final class Main {

    public static void main(String[] args) throws Exception {
        System.out.println("====================================================");
        System.out.println("   Concurrent Job Scheduler - Local Demo Runner     ");
        System.out.println("====================================================");

        try (Scheduler scheduler = new Scheduler(4, Duration.ofMillis(100), DispatchMode.STRICT_PRIORITY, true)) {
            scheduler.addListener(new JobListener() {
                @Override
                public void onStarted(String jobId, int attempt) {
                    System.out.printf("[EVENT] Started %s (attempt %d)%n", jobId, attempt);
                }

                @Override
                public void onRetry(String jobId, int attempt, long delayMillis, Throwable error) {
                    System.out.printf("[EVENT] Retrying %s after attempt %d in %d ms (%s)%n",
                            jobId, attempt, delayMillis, error.getMessage());
                }

                @Override
                public void onSucceeded(String jobId, JobResult<?> result) {
                    System.out.printf("[EVENT] Succeeded %s -> %s%n", jobId, result.getValue());
                }
            });

            AtomicInteger flakyCount = new AtomicInteger(0);
            RetryPolicy retry = new RetryPolicy(3, Duration.ofMillis(30), 2.0, Duration.ofMillis(200), 0.2);

            Job<String> fetch = new Job<>("fetch-data", 10, () -> {
                if (flakyCount.incrementAndGet() == 1) {
                    throw new RuntimeException("temporary network blip");
                }
                return "raw-payload";
            }, retry, List.of(), Duration.ofSeconds(2));

            Job<String> transform = new Job<>("transform-data", 5, () -> "clean-payload",
                    RetryPolicy.noRetry(), List.of("fetch-data"));

            ScheduledFuture<?> heartbeat = scheduler.scheduleAtFixedRate(
                    new Job<>("heartbeat", 1, () -> "alive"),
                    0, 80, TimeUnit.MILLISECONDS);

            Future<JobResult<String>> fFetch = scheduler.submit(fetch);
            Future<JobResult<String>> fTransform = scheduler.submit(transform);

            System.out.println("Fetch result: " + fFetch.get(5, TimeUnit.SECONDS).getStatus());
            System.out.println("Transform result: " + fTransform.get(5, TimeUnit.SECONDS).getStatus());
            heartbeat.cancel(false);

            SchedulerMetrics m = scheduler.getMetrics();
            System.out.println("----------------------------------------------------");
            System.out.printf("Metrics: submitted=%d | succeeded=%d | failed=%d | cancelled=%d | retried=%d | avgLatency=%.2f ms%n",
                    m.getSubmittedCount(), m.getSucceededCount(), m.getFailedCount(),
                    m.getCancelledCount(), m.getRetriedCount(), m.getAverageLatencyMillis());
            System.out.println("====================================================");
        }
    }
}
