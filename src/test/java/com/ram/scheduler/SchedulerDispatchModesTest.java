package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerDispatchModesTest {

    @Test
    void multiQueueOrdersAndCompletesAllJobs() {
        MultiQueue<Integer> mq = new MultiQueue<>(4);
        mq.offer(30);
        mq.offer(10);
        mq.offer(20);
        mq.offer(5);

        assertEquals(4, mq.size());
        List<Integer> drained = new ArrayList<>();
        mq.drainTo(drained);
        assertEquals(4, drained.size());
        assertEquals(0, mq.size());
    }

    @Test
    void multiQueueSupportsCustomStickinessAndValidatesArgs() {
        assertThrows(IllegalArgumentException.class, () -> new MultiQueue<Integer>(1, 4));
        assertThrows(IllegalArgumentException.class, () -> new MultiQueue<Integer>(4, 0));

        MultiQueue<Integer> mq = new MultiQueue<>(4, 2);
        mq.offer(15);
        mq.offer(5);
        mq.offer(25);
        assertEquals(3, mq.size());
        assertNotNull(mq.poll());
        assertNotNull(mq.poll());
        assertNotNull(mq.poll());
        assertNull(mq.poll());
    }

    @Test
    void schedulerWithMultiQueueExecutesJobs() throws Exception {
        try (Scheduler scheduler = new Scheduler(4, null, DispatchMode.MULTI_QUEUE, true)) {
            List<Future<JobResult<Integer>>> futures = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                final int idx = i;
                futures.add(scheduler.submit(new Job<>("mq-" + i, i % 5, () -> idx)));
            }
            for (Future<JobResult<Integer>> f : futures) {
                assertEquals(JobStatus.SUCCESS, f.get(2, TimeUnit.SECONDS).getStatus());
            }
            assertEquals(50, scheduler.getMetrics().getSucceededCount());
            assertTrue(scheduler.getMetrics().getMaxLatencyMillis() >= 0.0);
        }
    }

    @Test
    void schedulerWithWorkStealingExecutesDag() throws Exception {
        try (Scheduler scheduler = new Scheduler(4, null, DispatchMode.WORK_STEALING, true)) {
            Job<String> root = new Job<>("ws-root", 1, () -> "root");
            Job<String> child = new Job<>("ws-child", 1, () -> "child",
                    RetryPolicy.noRetry(), List.of("ws-root"));

            Future<JobResult<String>> fRoot = scheduler.submit(root);
            Future<JobResult<String>> fChild = scheduler.submit(child);

            assertEquals(JobStatus.SUCCESS, fRoot.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.SUCCESS, fChild.get(2, TimeUnit.SECONDS).getStatus());
        }
    }
}
