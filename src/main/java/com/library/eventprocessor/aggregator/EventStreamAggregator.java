package com.library.eventprocessor.aggregator;

import com.library.eventprocessor.model.Event;
import com.library.eventprocessor.model.EventStats;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Public entry point for the event-stream aggregation library.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * Stream<Event> events = ...; // from file, message queue, generator, etc.
 * Map<String, EventStats> stats = EventStreamAggregator.aggregate(events);
 * }</pre>
 *
 * <h2>Parallel execution</h2>
 * Pass a parallel stream to enable multi-threaded processing:
 * <pre>{@code
 * Map<String, EventStats> stats = EventStreamAggregator.aggregate(events.parallel());
 * }</pre>
 *
 * <h2>Guarantees</h2>
 * <ul>
 *   <li><strong>Thread-safe:</strong> the internal accumulator is safe for concurrent access.</li>
 *   <li><strong>Stream-based:</strong> events are processed one at a time; no full materialisation.</li>
 *   <li><strong>Deduplication:</strong> duplicate (id + timestamp) pairs are silently dropped.</li>
 *   <li><strong>Validation:</strong> events with NaN or negative values are discarded.</li>
 *   <li><strong>Immutable result:</strong> the returned map is unmodifiable.</li>
 * </ul>
 *
 * <h2>Complexity</h2>
 * <ul>
 *   <li>Time:  O(n) — linear in the number of input events.</li>
 *   <li>Space: O(u + d) — where {@code u} is the number of unique ids and
 *       {@code d} is the number of distinct (id, timestamp) pairs (for dedup).</li>
 * </ul>
 */
public final class EventStreamAggregator {

    private EventStreamAggregator() {
        // not instantiable — all methods are static
    }

    /**
     * Aggregates a potentially unbounded stream of events into per-id statistics.
     *
     * <p>The stream is consumed exactly once and is closed by this method upon completion.
     * Pass a {@link Stream#parallel() parallel stream} to leverage multiple CPU cores.
     *
     * @param events a finite stream of {@link Event} objects; must not be {@code null}.
     *               Individual null elements within the stream are treated as invalid and discarded.
     * @return an unmodifiable {@link Map} from event id to its aggregated {@link EventStats};
     *         never {@code null}, empty if the stream contained no valid events.
     * @throws NullPointerException if {@code events} itself is {@code null}
     */
    public static Map<String, EventStats> aggregate(Stream<Event> events) {
        Objects.requireNonNull(events, "events stream must not be null");

        try (events) {
            return events.collect(EventStatsCollector.INSTANCE);
        }
    }
}
