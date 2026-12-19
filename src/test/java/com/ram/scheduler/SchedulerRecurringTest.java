package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerRecurringTest {

    @Test
    void scheduleAtFixedRateExecutesRepeatedlyUntilCancelled() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            CountDownLatch latch = new CountDownLatch(3);
            AtomicInteger runs = new AtomicInteger(0);

            Job<Integer> recurring = new Job<>("heartbeat", 5, () -> {
                int count = runs.incrementAndGet();
                latch.countDown();
                return count;
            });

            ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(recurring, 0, 25, TimeUnit.MILLISECONDS);
            assertTrue(latch.await(2, TimeUnit.SECONDS));
            future.cancel(false);

            int countAtCancel = runs.get();
            assertTrue(countAtCancel >= 3);
        }
    }

    @Test
    void scheduleWithFixedDelayExecutesRepeatedly() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            CountDownLatch latch = new CountDownLatch(2);
            AtomicInteger runs = new AtomicInteger(0);

            Job<Integer> recurring = new Job<>("cleanup", 1, () -> {
                int count = runs.incrementAndGet();
                latch.countDown();
                return count;
            });

            ScheduledFuture<?> future = scheduler.scheduleWithFixedDelay(recurring, 0, 20, TimeUnit.MILLISECONDS);
            assertTrue(latch.await(2, TimeUnit.SECONDS));
            future.cancel(false);

            assertTrue(runs.get() >= 2);
        }
    }
}
