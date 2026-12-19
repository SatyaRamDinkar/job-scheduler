package com.ram.scheduler;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Configures retry behavior with exponential backoff and optional jitter for a {@link Job}.
 */
public final class RetryPolicy {
    private final int maxAttempts;
    private final Duration initialDelay;
    private final double backoffMultiplier;
    private final Duration maxDelay;
    private final double jitterFactor;

    /**
     * Creates a retry policy with no jitter.
     *
     * @param maxAttempts       maximum total attempts (must be &gt;= 1)
     * @param initialDelay      delay before the first retry (must be non-negative)
     * @param backoffMultiplier multiplier applied to the delay after each failed attempt (must be &gt;= 1.0)
     * @param maxDelay          upper bound on any single retry delay (must be &gt;= initialDelay)
     */
    public RetryPolicy(int maxAttempts, Duration initialDelay, double backoffMultiplier, Duration maxDelay) {
        this(maxAttempts, initialDelay, backoffMultiplier, maxDelay, 0.0);
    }

    /**
     * Creates a retry policy with optional jitter.
     *
     * @param maxAttempts       maximum total attempts (must be &gt;= 1)
     * @param initialDelay      delay before the first retry (must be non-negative)
     * @param backoffMultiplier multiplier applied to the delay after each failed attempt (must be &gt;= 1.0)
     * @param maxDelay          upper bound on any single retry delay (must be &gt;= initialDelay)
     * @param jitterFactor      randomization factor in {@code [0.0, 1.0]} applied to computed delay
     */
    public RetryPolicy(int maxAttempts, Duration initialDelay, double backoffMultiplier,
                       Duration maxDelay, double jitterFactor) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        Objects.requireNonNull(initialDelay, "initialDelay must not be null");
        Objects.requireNonNull(maxDelay, "maxDelay must not be null");
        if (initialDelay.isNegative()) {
            throw new IllegalArgumentException("initialDelay must be >= 0");
        }
        if (backoffMultiplier < 1.0) {
            throw new IllegalArgumentException("backoffMultiplier must be >= 1.0");
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= initialDelay");
        }
        if (jitterFactor < 0.0 || jitterFactor > 1.0) {
            throw new IllegalArgumentException("jitterFactor must be in [0.0, 1.0]");
        }
        this.maxAttempts = maxAttempts;
        this.initialDelay = initialDelay;
        this.backoffMultiplier = backoffMultiplier;
        this.maxDelay = maxDelay;
        this.jitterFactor = jitterFactor;
    }

    /**
     * Returns a policy that executes the job once with no retries.
     *
     * @return a no-retry {@link RetryPolicy}
     */
    public static RetryPolicy noRetry() {
        return new RetryPolicy(1, Duration.ZERO, 1.0, Duration.ZERO);
    }

    /**
     * Returns the maximum number of attempts (initial try + retries).
     *
     * @return max attempts
     */
    public int getMaxAttempts() {
        return maxAttempts;
    }

    /**
     * Returns the initial backoff delay before the first retry.
     *
     * @return initial delay
     */
    public Duration getInitialDelay() {
        return initialDelay;
    }

    /**
     * Returns the exponential backoff multiplier.
     *
     * @return backoff multiplier
     */
    public double getBackoffMultiplier() {
        return backoffMultiplier;
    }

    /**
     * Returns the maximum delay between retries.
     *
     * @return max delay
     */
    public Duration getMaxDelay() {
        return maxDelay;
    }

    /**
     * Returns the jitter factor in {@code [0.0, 1.0]}.
     *
     * @return jitter factor
     */
    public double getJitterFactor() {
        return jitterFactor;
    }

    /**
     * Computes the backoff delay in milliseconds for a given retry index (1-based: 1 = first retry),
     * applying exponential backoff, capping at {@link #getMaxDelay()}, and applying jitter if configured.
     *
     * @param retryNumber 1-based retry index
     * @return delay in milliseconds
     */
    public long computeDelayMillis(int retryNumber) {
        if (retryNumber < 1) {
            return 0L;
        }
        double scaled = initialDelay.toMillis() * Math.pow(backoffMultiplier, retryNumber - 1);
        long capped = Math.min(maxDelay.toMillis(), Math.round(scaled));
        if (jitterFactor > 0.0 && capped > 0L) {
            double minFactor = 1.0 - jitterFactor;
            double maxFactor = 1.0 + jitterFactor;
            double factor = ThreadLocalRandom.current().nextDouble(minFactor, maxFactor);
            capped = Math.min(maxDelay.toMillis(), Math.round(capped * factor));
        }
        return Math.max(0L, capped);
    }
}
