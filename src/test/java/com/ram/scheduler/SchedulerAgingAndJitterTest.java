package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerAgingAndJitterTest {

    @Test
    void retryPolicyJitterStaysWithinBounds() {
        RetryPolicy policy = new RetryPolicy(3, Duration.ofMillis(100), 2.0, Duration.ofMillis(500), 0.25);
        for (int i = 0; i < 20; i++) {
            long delay = policy.computeDelayMillis(1);
            assertTrue(delay >= 75 && delay <= 125, "Expected delay in [75, 125], got " + delay);
        }
    }

    @Test
    void timerDrivenRetryDoesNotBlockWorkerThreadDuringBackoff() throws Exception {
        // Single-threaded pool: if retry slept on the worker, the second job would wait for backoff.
        try (Scheduler scheduler = new Scheduler(1)) {
            AtomicInteger flakyCalls = new AtomicInteger(0);
            List<String> events = Collections.synchronizedList(new ArrayList<>());

            RetryPolicy policy = new RetryPolicy(2, Duration.ofMillis(120), 1.0, Duration.ofMillis(120));
            Job<String> flaky = new Job<>("flaky", 5, () -> {
                if (flakyCalls.incrementAndGet() == 1) {
                    events.add("flaky-fail");
                    throw new RuntimeException("transient");
                }
                events.add("flaky-success");
                return "ok";
            }, policy, List.of());

            Future<JobResult<String>> flakyFuture = scheduler.submit(flaky);
            // Give flaky a moment to fail its first attempt and enter timer-driven backoff.
            Thread.sleep(20);

            Future<JobResult<String>> otherFuture = scheduler.submit(new Job<>("other", 1, () -> {
                events.add("other");
                return "other-ok";
            }));

            assertEquals(JobStatus.SUCCESS, otherFuture.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.SUCCESS, flakyFuture.get(2, TimeUnit.SECONDS).getStatus());

            // "other" should have run while "flaky" was waiting on its timer-driven backoff.
            assertEquals(List.of("flaky-fail", "other", "flaky-success"), events);
        }
    }

    @Test
    void priorityAgingPreventsStarvation() throws Exception {
        // Aging interval of 20ms: after 100ms, a priority-1 job has effective priority >= 6.
        try (Scheduler scheduler = new Scheduler(1, Duration.ofMillis(20))) {
            CountDownLatch blockerStarted = new CountDownLatch(1);
            CountDownLatch releaseBlocker = new CountDownLatch(1);
            List<String> order = Collections.synchronizedList(new ArrayList<>());

            scheduler.submit(new Job<>("blocker", 100, () -> {
                blockerStarted.countDown();
                releaseBlocker.await(2, TimeUnit.SECONDS);
                return "done";
            }));
            assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

            Future<JobResult<String>> oldLow = scheduler.submit(new Job<>("old-low", 1, () -> {
                order.add("old-low");
                return "old-low";
            }));

            // Wait long enough for old-low to age above priority 3.
            Thread.sleep(100);

            Future<JobResult<String>> freshMed = scheduler.submit(new Job<>("fresh-med", 3, () -> {
                order.add("fresh-med");
                return "fresh-med";
            }));

            releaseBlocker.countDown();
            oldLow.get(2, TimeUnit.SECONDS);
            freshMed.get(2, TimeUnit.SECONDS);

            assertEquals(List.of("old-low", "fresh-med"), order);
        }
    }
}
