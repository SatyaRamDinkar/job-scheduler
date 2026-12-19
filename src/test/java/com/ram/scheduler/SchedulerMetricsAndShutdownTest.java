package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerMetricsAndShutdownTest {

    @Test
    void metricsTrackSubmittedSucceededFailedRetriedAndCancelled() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            AtomicInteger flakyCalls = new AtomicInteger(0);
            RetryPolicy retryOnce = new RetryPolicy(2, Duration.ofMillis(5), 1.0, Duration.ofMillis(5));

            Future<JobResult<String>> ok = scheduler.submit(new Job<>("ok", 1, () -> {
                if (flakyCalls.incrementAndGet() == 1) {
                    throw new RuntimeException("transient");
                }
                return "done";
            }, retryOnce, List.of()));

            Future<JobResult<String>> fail = scheduler.submit(new Job<>("fail", 1, () -> {
                throw new IllegalStateException("permanent");
            }));

            Future<JobResult<String>> dep = scheduler.submit(new Job<>("dep", 1, () -> "never",
                    RetryPolicy.noRetry(), List.of("fail")));

            assertEquals(JobStatus.SUCCESS, ok.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.FAILED, fail.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.CANCELLED, dep.get(2, TimeUnit.SECONDS).getStatus());

            SchedulerMetrics metrics = scheduler.getMetrics();
            assertEquals(3, metrics.getSubmittedCount());
            assertEquals(1, metrics.getSucceededCount());
            assertEquals(1, metrics.getFailedCount());
            assertEquals(1, metrics.getCancelledCount());
            assertEquals(1, metrics.getRetriedCount());
            assertEquals(0, metrics.getActiveCount());
            assertTrue(metrics.getAverageLatencyMillis() >= 0.0);
        }
    }

    @Test
    void shutdownNowCancelsPendingJobsWithoutHanging() throws Exception {
        Scheduler scheduler = new Scheduler(1);
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);

        scheduler.submit(new Job<>("blocker", 10, () -> {
            blockerStarted.countDown();
            releaseBlocker.await(5, TimeUnit.SECONDS);
            return "done";
        }));
        assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

        Future<JobResult<String>> queued = scheduler.submit(new Job<>("queued", 1, () -> "queued"));
        Future<JobResult<String>> dependent = scheduler.submit(new Job<>("dependent", 1, () -> "dep",
                RetryPolicy.noRetry(), List.of("queued")));

        scheduler.shutdownNow();

        assertEquals(JobStatus.CANCELLED, queued.get(2, TimeUnit.SECONDS).getStatus());
        assertEquals(JobStatus.CANCELLED, dependent.get(2, TimeUnit.SECONDS).getStatus());
    }
}
