package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerCancellationAndTimeoutTest {

    @Test
    void cancelPendingJobCancelsItAndItsDependents() throws Exception {
        try (Scheduler scheduler = new Scheduler(1)) {
            CountDownLatch blockerStarted = new CountDownLatch(1);
            CountDownLatch releaseBlocker = new CountDownLatch(1);

            scheduler.submit(new Job<>("blocker", 10, () -> {
                blockerStarted.countDown();
                releaseBlocker.await(2, TimeUnit.SECONDS);
                return "done";
            }));
            assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

            Job<String> parent = new Job<>("parent", 1, () -> "parent-ok");
            Job<String> child = new Job<>("child", 1, () -> "child-ok",
                    RetryPolicy.noRetry(), List.of("parent"));

            Future<JobResult<String>> parentFuture = scheduler.submit(parent);
            Future<JobResult<String>> childFuture = scheduler.submit(child);

            assertTrue(scheduler.cancelJob("parent"));
            releaseBlocker.countDown();

            assertEquals(JobStatus.CANCELLED, parentFuture.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.CANCELLED, childFuture.get(2, TimeUnit.SECONDS).getStatus());
        }
    }

    @Test
    void cancelInFlightJobInterruptsWorkerAndCancelsDependents() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch interrupted = new CountDownLatch(1);

            Job<String> running = new Job<>("running", 1, () -> {
                started.countDown();
                try {
                    Thread.sleep(5_000);
                } catch (InterruptedException e) {
                    interrupted.countDown();
                    throw e;
                }
                return "done";
            });
            Job<String> dependent = new Job<>("dependent", 1, () -> "should-not-run",
                    RetryPolicy.noRetry(), List.of("running"));

            Future<JobResult<String>> runningFuture = scheduler.submit(running);
            Future<JobResult<String>> dependentFuture = scheduler.submit(dependent);

            assertTrue(started.await(2, TimeUnit.SECONDS));
            assertTrue(scheduler.cancelJob("running"));
            assertTrue(interrupted.await(2, TimeUnit.SECONDS));

            assertEquals(JobStatus.CANCELLED, runningFuture.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.CANCELLED, dependentFuture.get(2, TimeUnit.SECONDS).getStatus());
        }
    }

    @Test
    void jobExceedingTimeoutFailsWithTimeoutException() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            Job<String> slowJob = new Job<>(
                    "slow",
                    1,
                    () -> {
                        Thread.sleep(2_000);
                        return "too-late";
                    },
                    RetryPolicy.noRetry(),
                    List.of(),
                    Duration.ofMillis(50)
            );

            Future<JobResult<String>> future = scheduler.submit(slowJob);
            JobResult<String> result = future.get(2, TimeUnit.SECONDS);

            assertEquals(JobStatus.FAILED, result.getStatus());
            assertEquals(1, result.getAttemptCount());
            assertTrue(result.getError().isPresent());
            assertInstanceOf(TimeoutException.class, result.getError().get());
        }
    }
}
