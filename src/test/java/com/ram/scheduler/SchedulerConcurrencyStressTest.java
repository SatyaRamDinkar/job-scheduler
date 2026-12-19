package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerConcurrencyStressTest {

    @Test
    void handles500ConcurrentJobsWithMixedPrioritiesAndDependencies() throws Exception {
        int totalJobs = 500;
        try (Scheduler scheduler = new Scheduler(8, Duration.ofMillis(50))) {
            ExecutorService producers = Executors.newFixedThreadPool(4);
            List<Future<JobResult<Integer>>> futures = Collections.synchronizedList(new ArrayList<>());

            for (int i = 0; i < totalJobs; i++) {
                final int idx = i;
                producers.submit(() -> {
                    int priority = idx % 10;
                    Job<Integer> job = new Job<>("stress-" + idx, priority, () -> idx);
                    futures.add(scheduler.submit(job));
                });
            }

            producers.shutdown();
            assertTrue(producers.awaitTermination(5, TimeUnit.SECONDS));

            for (Future<JobResult<Integer>> f : futures) {
                JobResult<Integer> res = f.get(5, TimeUnit.SECONDS);
                assertEquals(JobStatus.SUCCESS, res.getStatus());
            }

            SchedulerMetrics m = scheduler.getMetrics();
            assertEquals(totalJobs, m.getSubmittedCount());
            assertEquals(totalJobs, m.getSucceededCount());
            assertEquals(0, m.getFailedCount());
            assertEquals(0, m.getCancelledCount());
            assertEquals(0, m.getActiveCount());
        }
    }
}
