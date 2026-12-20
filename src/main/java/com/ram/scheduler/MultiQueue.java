package com.ram.scheduler;

import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Relaxed concurrent priority queue inspired by MultiQueue (Rihani et al., 2014).
 *
 * <p>Maintains {@code numQueues} independent {@link PriorityQueue} shards, each guarded by its own
 * {@link ReentrantLock}. Inserts pick a random shard; removals sample two random shards and poll
 * from the one with the higher-priority (smaller) head element, reducing head-of-queue contention.
 *
 * @param <E> element type, must be {@link Comparable}
 */
public final class MultiQueue<E extends Comparable<? super E>> extends AbstractQueue<E> implements BlockingQueue<E> {
    private final List<PriorityQueue<E>> shards;
    private final List<ReentrantLock> locks;
    private final int stickiness;
    private final ThreadLocal<int[]> stickyState = ThreadLocal.withInitial(() -> new int[]{-1, 0});
    private final AtomicInteger totalSize = new AtomicInteger(0);
    private final ReentrantLock notEmptyLock = new ReentrantLock();
    private final Condition notEmpty = notEmptyLock.newCondition();

    /**
     * Creates a {@code MultiQueue} with {@code numQueues} internal shards and default stickiness (4).
     *
     * @param numQueues number of internal priority queues (must be &gt;= 2)
     */
    public MultiQueue(int numQueues) {
        this(numQueues, 4);
    }

    /**
     * Creates a {@code MultiQueue} with {@code numQueues} internal shards and configurable
     * thread-local stickiness (Williams et al., 2021/2025) to improve cache locality.
     *
     * @param numQueues  number of internal priority queues (must be &gt;= 2)
     * @param stickiness consecutive polls from the same shard before re-sampling (must be &gt;= 1)
     */
    public MultiQueue(int numQueues, int stickiness) {
        if (numQueues < 2) {
            throw new IllegalArgumentException("numQueues must be >= 2");
        }
        if (stickiness < 1) {
            throw new IllegalArgumentException("stickiness must be >= 1");
        }
        this.stickiness = stickiness;
        this.shards = new ArrayList<>(numQueues);
        this.locks = new ArrayList<>(numQueues);
        for (int i = 0; i < numQueues; i++) {
            shards.add(new PriorityQueue<>());
            locks.add(new ReentrantLock());
        }
    }

    @Override
    public boolean offer(E e) {
        Objects.requireNonNull(e, "element must not be null");
        int idx = ThreadLocalRandom.current().nextInt(shards.size());
        ReentrantLock lock = locks.get(idx);
        lock.lock();
        try {
            shards.get(idx).offer(e);
        } finally {
            lock.unlock();
        }
        totalSize.incrementAndGet();
        signalNotEmpty();
        return true;
    }

    @Override
    public E poll() {
        if (totalSize.get() == 0) {
            return null;
        }
        int[] state = stickyState.get();
        if (stickiness > 1 && state[0] >= 0 && state[1] > 0) {
            E stickyResult = pollShard(state[0]);
            if (stickyResult != null) {
                state[1]--;
                totalSize.decrementAndGet();
                return stickyResult;
            }
        }

        int n = shards.size();
        int i = ThreadLocalRandom.current().nextInt(n);
        int j = ThreadLocalRandom.current().nextInt(n);
        if (i == j) {
            j = (i + 1) % n;
        }

        E headI = peekShard(i);
        E headJ = peekShard(j);
        int chosen;
        if (headI == null && headJ == null) {
            // Fallback linear scan if both random shards happened to be empty
            return pollAnyNonEmpty();
        } else if (headI == null) {
            chosen = j;
        } else if (headJ == null) {
            chosen = i;
        } else {
            chosen = (headI.compareTo(headJ) <= 0) ? i : j;
        }

        E result = pollShard(chosen);
        if (result != null) {
            state[0] = chosen;
            state[1] = stickiness - 1;
            totalSize.decrementAndGet();
            return result;
        }
        return pollAnyNonEmpty();
    }

    @Override
    public E take() throws InterruptedException {
        while (true) {
            E item = poll();
            if (item != null) {
                return item;
            }
            notEmptyLock.lockInterruptibly();
            try {
                if (totalSize.get() == 0) {
                    notEmpty.await();
                }
            } finally {
                notEmptyLock.unlock();
            }
        }
    }

    @Override
    public E poll(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        while (true) {
            E item = poll();
            if (item != null) {
                return item;
            }
            if (nanos <= 0L) {
                return null;
            }
            notEmptyLock.lockInterruptibly();
            try {
                if (totalSize.get() == 0) {
                    nanos = notEmpty.awaitNanos(nanos);
                }
            } finally {
                notEmptyLock.unlock();
            }
        }
    }

    @Override
    public E peek() {
        E best = null;
        for (int i = 0; i < shards.size(); i++) {
            E candidate = peekShard(i);
            if (candidate != null && (best == null || candidate.compareTo(best) < 0)) {
                best = candidate;
            }
        }
        return best;
    }

    @Override
    public int size() {
        return totalSize.get();
    }

    @Override
    public void put(E e) {
        offer(e);
    }

    @Override
    public boolean offer(E e, long timeout, TimeUnit unit) {
        return offer(e);
    }

    @Override
    public int remainingCapacity() {
        return Integer.MAX_VALUE;
    }

    @Override
    public int drainTo(Collection<? super E> c) {
        return drainTo(c, Integer.MAX_VALUE);
    }

    @Override
    public int drainTo(Collection<? super E> c, int maxElements) {
        Objects.requireNonNull(c, "collection must not be null");
        int count = 0;
        while (count < maxElements) {
            E item = poll();
            if (item == null) {
                break;
            }
            c.add(item);
            count++;
        }
        return count;
    }

    @Override
    public Iterator<E> iterator() {
        List<E> snapshot = new ArrayList<>(totalSize.get());
        for (int i = 0; i < shards.size(); i++) {
            ReentrantLock lock = locks.get(i);
            lock.lock();
            try {
                snapshot.addAll(shards.get(i));
            } finally {
                lock.unlock();
            }
        }
        return snapshot.iterator();
    }

    private E peekShard(int idx) {
        ReentrantLock lock = locks.get(idx);
        lock.lock();
        try {
            return shards.get(idx).peek();
        } finally {
            lock.unlock();
        }
    }

    private E pollShard(int idx) {
        ReentrantLock lock = locks.get(idx);
        lock.lock();
        try {
            return shards.get(idx).poll();
        } finally {
            lock.unlock();
        }
    }

    private E pollAnyNonEmpty() {
        for (int i = 0; i < shards.size(); i++) {
            E item = pollShard(i);
            if (item != null) {
                totalSize.decrementAndGet();
                return item;
            }
        }
        return null;
    }

    private void signalNotEmpty() {
        notEmptyLock.lock();
        try {
            notEmpty.signal();
        } finally {
            notEmptyLock.unlock();
        }
    }
}
