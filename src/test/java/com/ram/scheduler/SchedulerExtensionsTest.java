package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerExtensionsTest {

    @Test
    void pruneCompletedKeepsDependencyGraphBounded() {
        DependencyGraph graph = new DependencyGraph();
        graph.addJob("p1", List.of());
        graph.addJob("c1", List.of("p1"));

        // Cannot prune p1 while c1 is still PENDING
        graph.markSucceeded("p1");
        assertFalse(graph.pruneCompleted("p1"));

        // Once c1 is terminal, both can be pruned
        graph.markSucceeded("c1");
        assertTrue(graph.pruneCompleted("p1"));
        assertTrue(graph.pruneCompleted("c1"));
        assertEquals(0, graph.size());
    }

    @Test
    void jobListenerReceivesLifecycleEventsAndExceptionsAreIsolated() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            List<String> events = Collections.synchronizedList(new ArrayList<>());
            scheduler.addListener(new JobListener() {
                @Override
                public void onSubmitted(String jobId) {
                    events.add("submitted:" + jobId);
                    throw new RuntimeException("listener bug");
                }

                @Override
                public void onStarted(String jobId, int attempt) {
                    events.add("started:" + jobId + ":" + attempt);
                }

                @Override
                public void onSucceeded(String jobId, JobResult<?> result) {
                    events.add("succeeded:" + jobId);
                }
            });

            Future<JobResult<String>> f = scheduler.submit(new Job<>("j1", 1, () -> "ok"));
            assertEquals(JobStatus.SUCCESS, f.get(2, TimeUnit.SECONDS).getStatus());
            assertTrue(events.contains("submitted:j1"));
            assertTrue(events.contains("started:j1:1"));
            assertTrue(events.contains("succeeded:j1"));
        }
    }

    @Test
    void deadLetterQueueCapturesAndReplaysFailedJobs() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            AtomicInteger attempts = new AtomicInteger(0);
            Job<String> job = new Job<>("dlq-job", 1, () -> {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("initial failure");
                }
                return "replayed-ok";
            });

            JobResult<String> first = scheduler.submit(job).get(2, TimeUnit.SECONDS);
            assertEquals(JobStatus.FAILED, first.getStatus());
            assertEquals(1, scheduler.getDeadLetterQueue().size());

            Future<? extends JobResult<?>> replayedFuture = scheduler.replayDeadLetter("dlq-job");
            JobResult<?> replayed = replayedFuture.get(2, TimeUnit.SECONDS);
            assertEquals(JobStatus.SUCCESS, replayed.getStatus());
            assertEquals("replayed-ok", replayed.getValue());
            assertEquals(0, scheduler.getDeadLetterQueue().size());
        }
    }
}
