package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerPriorityTest {

    @Test
    void higherPriorityJobsRunFirstWhenPoolIsBusy() throws Exception {
        try (Scheduler scheduler = new Scheduler(1)) {
            CountDownLatch blockerStarted = new CountDownLatch(1);
            CountDownLatch releaseBlocker = new CountDownLatch(1);
            List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());

            // Occupy the single worker thread so subsequent jobs queue in PriorityBlockingQueue.
            Future<JobResult<String>> blockerFuture = scheduler.submit(new Job<>("blocker", 0, () -> {
                blockerStarted.countDown();
                releaseBlocker.await(2, TimeUnit.SECONDS);
                return "done";
            }));

            assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

            Future<JobResult<String>> low = scheduler.submit(new Job<>("low", 1, () -> {
                executionOrder.add("low");
                return "low";
            }));
            Future<JobResult<String>> medium = scheduler.submit(new Job<>("medium", 5, () -> {
                executionOrder.add("medium");
                return "medium";
            }));
            Future<JobResult<String>> high = scheduler.submit(new Job<>("high", 10, () -> {
                executionOrder.add("high");
                return "high";
            }));

            releaseBlocker.countDown();

            blockerFuture.get(2, TimeUnit.SECONDS);
            high.get(2, TimeUnit.SECONDS);
            medium.get(2, TimeUnit.SECONDS);
            low.get(2, TimeUnit.SECONDS);

            assertEquals(List.of("high", "medium", "low"), executionOrder);
        }
    }
}
