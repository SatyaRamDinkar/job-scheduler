package com.ram.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;

/**
 * Tracks job dependencies, detects cycles via topological sort (Kahn's algorithm),
 * and determines when dependent jobs become ready to execute.
 *
 * <p>All public methods are {@code synchronized} on {@code this} to ensure atomic
 * cycle detection, graph updates, and state transitions across concurrent threads.
 */
public class DependencyGraph {

    public enum NodeState {
        PENDING,
        SUCCEEDED,
        FAILED,
        CANCELLED
    }

    private final Map<String, List<String>> dependencies = new HashMap<>();
    private final Map<String, Set<String>> dependents = new HashMap<>();
    private final Map<String, NodeState> states = new HashMap<>();

    /**
     * Registers a job and its dependencies in the graph.
     * Rejects duplicate job IDs and any dependency that would introduce a cycle.
     *
     * @param jobId         unique job identifier
     * @param dependencyIds IDs of jobs that must succeed before {@code jobId} can run
     * @throws IllegalArgumentException if {@code jobId} is already registered or if a cycle is detected
     */
    public synchronized void addJob(String jobId, List<String> dependencyIds) {
        Objects.requireNonNull(jobId, "jobId must not be null");
        Objects.requireNonNull(dependencyIds, "dependencyIds must not be null");
        if (states.containsKey(jobId)) {
            throw new IllegalArgumentException("Duplicate job ID: " + jobId);
        }
        if (dependencyIds.contains(jobId)) {
            throw new IllegalArgumentException("Cycle detected: job " + jobId + " depends on itself");
        }

        // Tentatively add edges, then validate with topological sort.
        List<String> depsCopy = List.copyOf(dependencyIds);
        dependencies.put(jobId, depsCopy);
        states.put(jobId, NodeState.PENDING);
        for (String dep : depsCopy) {
            dependents.computeIfAbsent(dep, k -> new HashSet<>()).add(jobId);
        }

        if (hasCycleFrom(jobId)) {
            // Roll back tentative additions so the graph remains valid.
            dependencies.remove(jobId);
            states.remove(jobId);
            for (String dep : depsCopy) {
                Set<String> set = dependents.get(dep);
                if (set != null) {
                    set.remove(jobId);
                    if (set.isEmpty()) {
                        dependents.remove(dep);
                    }
                }
            }
            throw new IllegalArgumentException("Cycle detected involving job: " + jobId);
        }
    }

    /**
     * Returns {@code true} if all dependencies of {@code jobId} have succeeded.
     *
     * @param jobId the job ID to check
     * @return {@code true} if ready to run
     */
    public synchronized boolean isReady(String jobId) {
        List<String> deps = dependencies.get(jobId);
        if (deps == null || deps.isEmpty()) {
            return true;
        }
        for (String dep : deps) {
            if (states.get(dep) != NodeState.SUCCEEDED) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns {@code true} if any dependency of {@code jobId} has failed or been cancelled.
     *
     * @param jobId the job ID to check
     * @return {@code true} if a dependency has terminally failed or been cancelled
     */
    public synchronized boolean hasFailedDependency(String jobId) {
        List<String> deps = dependencies.get(jobId);
        if (deps == null) {
            return false;
        }
        for (String dep : deps) {
            NodeState state = states.get(dep);
            if (state == NodeState.FAILED || state == NodeState.CANCELLED) {
                return true;
            }
        }
        return false;
    }

    /**
     * Marks {@code jobId} as succeeded and returns the IDs of dependent jobs
     * that are now ready to run (all their dependencies have succeeded).
     *
     * @param jobId the completed job ID
     * @return list of newly ready dependent job IDs
     */
    public synchronized List<String> markSucceeded(String jobId) {
        states.put(jobId, NodeState.SUCCEEDED);
        List<String> ready = new ArrayList<>();
        Set<String> children = dependents.getOrDefault(jobId, Set.of());
        for (String child : children) {
            if (states.get(child) == NodeState.PENDING && isReady(child)) {
                ready.add(child);
            }
        }
        return ready;
    }

    /**
     * Marks {@code jobId} as failed and returns all pending dependent job IDs
     * that can no longer run.
     *
     * @param jobId the failed job ID
     * @return list of dependent job IDs that must be cancelled
     */
    public synchronized List<String> markFailed(String jobId) {
        states.put(jobId, NodeState.FAILED);
        return collectPendingDependents(jobId);
    }

    /**
     * Marks {@code jobId} as cancelled and returns all pending dependent job IDs
     * that can no longer run.
     *
     * @param jobId the cancelled job ID
     * @return list of dependent job IDs that must be cancelled
     */
    public synchronized List<String> markCancelled(String jobId) {
        states.put(jobId, NodeState.CANCELLED);
        return collectPendingDependents(jobId);
    }

    /**
     * Evicts a terminal job ({@code SUCCEEDED}, {@code FAILED}, or {@code CANCELLED})
     * from internal maps if it has no remaining {@code PENDING} dependents, preventing
     * unbounded memory growth in long-running schedulers.
     *
     * @param jobId the job ID to prune
     * @return {@code true} if the job was pruned, {@code false} otherwise
     */
    public synchronized boolean pruneCompleted(String jobId) {
        NodeState state = states.get(jobId);
        if (state == null || state == NodeState.PENDING) {
            return false;
        }
        Set<String> children = dependents.getOrDefault(jobId, Set.of());
        for (String child : children) {
            if (states.get(child) == NodeState.PENDING) {
                return false;
            }
        }
        states.remove(jobId);
        List<String> deps = dependencies.remove(jobId);
        if (deps != null) {
            for (String dep : deps) {
                Set<String> set = dependents.get(dep);
                if (set != null) {
                    set.remove(jobId);
                    if (set.isEmpty()) {
                        dependents.remove(dep);
                    }
                }
            }
        }
        dependents.remove(jobId);
        return true;
    }

    /**
     * Returns the number of jobs currently tracked in the dependency graph.
     *
     * @return tracked job count
     */
    public synchronized int size() {
        return states.size();
    }

    /**
     * Computes a topological ordering of all registered jobs using Kahn's algorithm.
     *
     * @return list of job IDs in valid execution order
     * @throws IllegalStateException if a cycle exists in the graph
     */
    public synchronized List<String> topologicalOrder() {
        Map<String, Integer> inDegree = new HashMap<>();
        for (String node : states.keySet()) {
            inDegree.put(node, 0);
        }
        for (Map.Entry<String, List<String>> entry : dependencies.entrySet()) {
            String node = entry.getKey();
            int count = 0;
            for (String dep : entry.getValue()) {
                if (states.containsKey(dep)) {
                    count++;
                }
            }
            inDegree.put(node, count);
        }

        Queue<String> queue = new ArrayDeque<>();
        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }

        List<String> order = new ArrayList<>();
        while (!queue.isEmpty()) {
            String current = queue.poll();
            order.add(current);
            for (String child : dependents.getOrDefault(current, Set.of())) {
                int updated = inDegree.get(child) - 1;
                inDegree.put(child, updated);
                if (updated == 0) {
                    queue.add(child);
                }
            }
        }

        if (order.size() != states.size()) {
            throw new IllegalStateException("Cycle detected in dependency graph");
        }
        return order;
    }

    private boolean hasCycleFrom(String startNode) {
        // Incremental cycle detection: a cycle involving startNode exists iff startNode
        // is reachable from itself by following dependency edges.
        Set<String> visited = new HashSet<>();
        Queue<String> queue = new ArrayDeque<>(dependencies.getOrDefault(startNode, List.of()));
        while (!queue.isEmpty()) {
            String current = queue.poll();
            if (current.equals(startNode)) {
                return true;
            }
            if (visited.add(current)) {
                List<String> nextDeps = dependencies.get(current);
                if (nextDeps != null) {
                    queue.addAll(nextDeps);
                }
            }
        }
        return false;
    }

    private List<String> collectPendingDependents(String rootId) {
        List<String> cancelled = new ArrayList<>();
        Queue<String> queue = new ArrayDeque<>(dependents.getOrDefault(rootId, Set.of()));
        while (!queue.isEmpty()) {
            String child = queue.poll();
            if (states.get(child) == NodeState.PENDING) {
                states.put(child, NodeState.CANCELLED);
                cancelled.add(child);
                queue.addAll(dependents.getOrDefault(child, Set.of()));
            }
        }
        return cancelled;
    }
}
