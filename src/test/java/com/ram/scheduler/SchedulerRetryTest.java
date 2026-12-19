package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerRetryTest {

    @Test
    void retriesUntilSuccessAndReportsAttemptCount() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            AtomicInteger calls = new AtomicInteger(0);
            RetryPolicy policy = new RetryPolicy(4, Duration.ofMillis(10), 2.0, Duration.ofMillis(100));

            Job<String> job = new Job<>("flaky-job", 1, () -> {
                int current = calls.incrementAndGet();
                if (current < 3) {
                    throw new RuntimeException("transient failure #" + current);
                }
                return "recovered";
            }, policy, null);

            Future<JobResult<String>> future = scheduler.submit(job);
            JobResult<String> result = future.get(2, TimeUnit.SECONDS);

            assertEquals(JobStatus.SUCCESS, result.getStatus());
            assertEquals("recovered", result.getValue());
            assertEquals(3, result.getAttemptCount());
            assertEquals(3, calls.get());
        }
    }

    @Test
    void exhaustsMaxAttemptsAndReturnsFailed() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            AtomicInteger calls = new AtomicInteger(0);
            RetryPolicy policy = new RetryPolicy(3, Duration.ofMillis(5), 2.0, Duration.ofMillis(50));

            Job<String> job = new Job<>("always-fails", 1, () -> {
                calls.incrementAndGet();
                throw new IllegalStateException("permanent failure");
            }, policy, null);

            Future<JobResult<String>> future = scheduler.submit(job);
            JobResult<String> result = future.get(2, TimeUnit.SECONDS);

            assertEquals(JobStatus.FAILED, result.getStatus());
            assertEquals(3, result.getAttemptCount());
            assertEquals(3, calls.get());
            assertTrue(result.getError().isPresent());
        }
    }

    @Test
    void exponentialBackoffCapsAtMaxDelay() {
        RetryPolicy policy = new RetryPolicy(5, Duration.ofMillis(10), 2.0, Duration.ofMillis(35));
        assertEquals(10L, policy.computeDelayMillis(1));
        assertEquals(20L, policy.computeDelayMillis(2));
        assertEquals(35L, policy.computeDelayMillis(3));
        assertEquals(35L, policy.computeDelayMillis(4));
    }
}
