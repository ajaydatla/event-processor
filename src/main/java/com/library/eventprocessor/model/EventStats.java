package com.library.eventprocessor.model;

/**
 * Immutable aggregated statistics for all valid, deduplicated events sharing the same {@code id}.
 *
 * <p>Instances are produced by {@link com.library.eventprocessor.aggregator.EventStreamAggregator}
 * and are safe to share across threads without further synchronization.
 *
 * @param id           the entity identifier
 * @param count        total number of valid, deduplicated events processed
 * @param minTimestamp the smallest epoch-millis timestamp observed
 * @param maxTimestamp the largest epoch-millis timestamp observed
 * @param mean         the arithmetic mean of the {@code value} field across all counted events
 */
public record EventStats(
        String id,
        long count,
        long minTimestamp,
        long maxTimestamp,
        double mean
) {
    /**
     * Returns a human-readable summary — useful for logging and debugging.
     */
    @Override
    public String toString() {
        return "EventStats{id='%s', count=%d, minTs=%d, maxTs=%d, mean=%.6f}"
                .formatted(id, count, minTimestamp, maxTimestamp, mean);
    }
}
