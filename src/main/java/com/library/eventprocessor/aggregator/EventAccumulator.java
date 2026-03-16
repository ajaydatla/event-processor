package com.library.eventprocessor.aggregator;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Mutable, thread-safe accumulator for a single event {@code id}.
 *
 * <p><strong>Design rationale:</strong>
 * <ul>
 *   <li>{@link LongAdder} is preferred over {@link java.util.concurrent.atomic.AtomicLong} for
 *       {@code count} because it reduces contention under high parallelism by maintaining
 *       a per-thread cell array — reads ({@code sum()}) are less frequent than writes.</li>
 *   <li>Min/max timestamps use a CAS loop on {@link AtomicLong} to avoid locks while
 *       still guaranteeing correctness under concurrent updates.</li>
 *   <li>The running mean is updated with Welford's online algorithm using a
 *       {@code synchronized} block on the accumulator instance. This keeps the
 *       mean calculation numerically stable without requiring a separate sum accumulator
 *       that could overflow for very large streams of large doubles.</li>
 *   <li>Deduplication is handled by a {@link ConcurrentHashMap}-backed set so membership
 *       tests are O(1) on average and safe for concurrent access.</li>
 * </ul>
 *
 * <p><strong>Memory:</strong> Each accumulator holds O(d) memory where {@code d} is the
 * number of distinct timestamps seen for this id (the dedup set). In the worst case this
 * equals the number of events, but in practice duplicate rates are low.
 */
final class EventAccumulator {

    // --- deduplication -------------------------------------------------------

    /**
     * Stores every timestamp already processed for this id.
     * Using a concurrent set avoids a dedicated lock for the dedup check.
     */
    private final Set<Long> seenTimestamps = Collections.newSetFromMap(new ConcurrentHashMap<>());

    // --- counters / stats ----------------------------------------------------

    private final LongAdder count = new LongAdder();
    private final AtomicLong minTimestamp = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong maxTimestamp = new AtomicLong(Long.MIN_VALUE);

    /**
     * Running mean and auxiliary count maintained by Welford's algorithm.
     * Both fields are guarded by {@code synchronized(this)}.
     */
    private double runningMean = 0.0;
    private long welfordCount = 0L; // mirrors count but inside the sync block

    // --- public API ----------------------------------------------------------

    /**
     * Attempts to record a new observation.
     *
     * @param timestamp epoch-millis of the event
     * @param value     the (already validated) value
     * @return {@code true} if the event was accepted (not a duplicate)
     */
    boolean record(long timestamp, double value) {
        // Try to add the timestamp to the seen-set atomically.
        // add() returns true only on the first insertion — this is our dedup gate.
        if (!seenTimestamps.add(timestamp)) {
            return false; // duplicate — skip
        }

        count.increment();
        updateMin(timestamp);
        updateMax(timestamp);
        updateMean(value);
        return true;
    }

    long getCount() {
        return count.sum();
    }

    long getMinTimestamp() {
        return minTimestamp.get();
    }

    long getMaxTimestamp() {
        return maxTimestamp.get();
    }

    synchronized double getMean() {
        return runningMean;
    }

    // --- private helpers -----------------------------------------------------

    private void updateMin(long ts) {
        long current;
        do {
            current = minTimestamp.get();
            if (ts >= current) return; // no update needed
        } while (!minTimestamp.compareAndSet(current, ts));
    }

    private void updateMax(long ts) {
        long current;
        do {
            current = maxTimestamp.get();
            if (ts <= current) return;
        } while (!maxTimestamp.compareAndSet(current, ts));
    }

    /**
     * Welford's online algorithm for computing the arithmetic mean incrementally.
     *
     * <p>This avoids summing all values (which could lose precision or overflow for
     * very large streams) and instead maintains a numerically stable running mean:
     * {@code mean_n = mean_{n-1} + (x - mean_{n-1}) / n}
     */
    private synchronized void updateMean(double value) {
        welfordCount++;
        runningMean += (value - runningMean) / welfordCount;
    }
}
