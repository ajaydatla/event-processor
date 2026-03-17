package com.library.eventprocessor.aggregator;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

final class EventAccumulator {

    private final Set<Long> seenTimestamps = Collections.newSetFromMap(new ConcurrentHashMap<>());


    private final LongAdder count = new LongAdder();
    private final AtomicLong minTimestamp = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong maxTimestamp = new AtomicLong(Long.MIN_VALUE);


    private double runningMean = 0.0;
    private long welfordCount = 0L; // mirrors count but inside the sync block


    boolean record(long timestamp, double value) {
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

    private synchronized void updateMean(double value) {
        welfordCount++;
        runningMean += (value - runningMean) / welfordCount;
    }
}
