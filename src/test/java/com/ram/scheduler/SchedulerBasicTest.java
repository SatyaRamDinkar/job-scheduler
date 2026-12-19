package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerBasicTest {

    @Test
    void submitSingleJobReturnsSuccessResult() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            Job<String> job = new Job<>("job-1", 1, () -> "hello-world");
            Future<JobResult<String>> future = scheduler.submit(job);

            JobResult<String> result = future.get(2, TimeUnit.SECONDS);
            assertEquals(JobStatus.SUCCESS, result.getStatus());
            assertEquals("hello-world", result.getValue());
            assertEquals(1, result.getAttemptCount());
            assertTrue(result.getError().isEmpty());
        }
    }

    @Test
    void submitFailingJobReturnsFailedResult() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            Job<String> job = new Job<>("job-fail", 1, () -> {
                throw new IllegalStateException("boom");
            });
            Future<JobResult<String>> future = scheduler.submit(job);

            JobResult<String> result = future.get(2, TimeUnit.SECONDS);
            assertEquals(JobStatus.FAILED, result.getStatus());
            assertNull(result.getValue());
            assertEquals(1, result.getAttemptCount());
            assertTrue(result.getError().isPresent());
            assertEquals("boom", result.getError().get().getMessage());
        }
    }

    @Test
    void submitMultipleJobsConcurrently() throws Exception {
        try (Scheduler scheduler = new Scheduler(4)) {
            List<Future<JobResult<Integer>>> futures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                final int idx = i;
                futures.add(scheduler.submit(new Job<>("job-" + i, 1, () -> idx * 2)));
            }

            for (int i = 0; i < 10; i++) {
                JobResult<Integer> result = futures.get(i).get(2, TimeUnit.SECONDS);
                assertEquals(JobStatus.SUCCESS, result.getStatus());
                assertEquals(i * 2, result.getValue());
            }
        }
    }

    @Test
    void submitAfterShutdownThrows() {
        Scheduler scheduler = new Scheduler(1);
        scheduler.shutdown();
        assertThrows(IllegalStateException.class,
                () -> scheduler.submit(new Job<>("job-after", 1, () -> "nope")));
    }
}
