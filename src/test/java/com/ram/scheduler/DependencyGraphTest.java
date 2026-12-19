package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DependencyGraphTest {

    @Test
    void dependentJobRunsOnlyAfterDependenciesSucceed() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            List<String> order = Collections.synchronizedList(new ArrayList<>());

            Job<String> jobA = new Job<>("A", 1, () -> {
                Thread.sleep(30);
                order.add("A");
                return "A-done";
            });
            Job<String> jobB = new Job<>("B", 1, () -> {
                order.add("B");
                return "B-done";
            });
            Job<String> jobC = new Job<>("C", 10, () -> {
                order.add("C");
                return "C-done";
            }, RetryPolicy.noRetry(), List.of("A", "B"));

            Future<JobResult<String>> fA = scheduler.submit(jobA);
            Future<JobResult<String>> fB = scheduler.submit(jobB);
            Future<JobResult<String>> fC = scheduler.submit(jobC);

            assertEquals(JobStatus.SUCCESS, fA.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.SUCCESS, fB.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.SUCCESS, fC.get(2, TimeUnit.SECONDS).getStatus());

            assertEquals("C", order.get(2));
        }
    }

    @Test
    void dependentJobIsCancelledWhenDependencyFails() throws Exception {
        try (Scheduler scheduler = new Scheduler(2)) {
            Job<String> parent = new Job<>("parent", 1, () -> {
                throw new RuntimeException("parent failed");
            });
            Job<String> child = new Job<>("child", 1, () -> "should-not-run",
                    RetryPolicy.noRetry(), List.of("parent"));

            Future<JobResult<String>> fParent = scheduler.submit(parent);
            Future<JobResult<String>> fChild = scheduler.submit(child);

            assertEquals(JobStatus.FAILED, fParent.get(2, TimeUnit.SECONDS).getStatus());
            assertEquals(JobStatus.CANCELLED, fChild.get(2, TimeUnit.SECONDS).getStatus());
        }
    }

    @Test
    void rejectsCyclesInDependencyGraph() {
        DependencyGraph graph = new DependencyGraph();
        graph.addJob("A", List.of("B"));
        graph.addJob("B", List.of("C"));

        assertThrows(IllegalArgumentException.class, () -> graph.addJob("C", List.of("A")));
    }

    @Test
    void rejectsSelfDependency() {
        DependencyGraph graph = new DependencyGraph();
        assertThrows(IllegalArgumentException.class, () -> graph.addJob("self", List.of("self")));
    }
}
