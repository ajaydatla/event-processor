package com.library.eventprocessor.aggregator;

import com.library.eventprocessor.model.Event;
import com.library.eventprocessor.model.EventStats;
import com.library.eventprocessor.util.EventValidator;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collector;
import java.util.stream.Collectors;

final class EventStatsCollector
        implements Collector<Event, Map<String, EventAccumulator>, Map<String, EventStats>> {

    static final EventStatsCollector INSTANCE = new EventStatsCollector();

    private EventStatsCollector() {}

    @Override
    public Supplier<Map<String, EventAccumulator>> supplier() {
        return ConcurrentHashMap::new;
    }

    @Override
    public BiConsumer<Map<String, EventAccumulator>, Event> accumulator() {
        return (map, event) -> {
            if (!EventValidator.isValid(event)) {
                return; // discard invalid events early
            }
            // computeIfAbsent is atomic on ConcurrentHashMap — no double-creation race.
            EventAccumulator acc = map.computeIfAbsent(event.id(), id -> new EventAccumulator());
            acc.record(event.timestamp(), event.value());
        };
    }

    @Override
    public BinaryOperator<Map<String, EventAccumulator>> combiner() {
        return (left, right) -> {
            // This path is only exercised in non-CONCURRENT usage.
            // Merge right into left.
            right.forEach((id, rightAcc) ->
                    left.merge(id, rightAcc, (leftAcc, rAcc) -> {
                        // Re-drain rAcc into leftAcc is complex; in practice the CONCURRENT
                        // characteristic means this is not called. For correctness in edge
                        // cases we throw to surface any unexpected usage.
                        throw new UnsupportedOperationException(
                                "Combiner invoked unexpectedly — ensure CONCURRENT characteristic is honored.");
                    })
            );
            return left;
        };
    }

    @Override
    public Function<Map<String, EventAccumulator>, Map<String, EventStats>> finisher() {
        return accumulatorMap -> accumulatorMap.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        e -> toStats(e.getKey(), e.getValue())
                ));
    }

    @Override
    public Set<Characteristics> characteristics() {
        // CONCURRENT  → accumulator() may be called from multiple threads on the same container.
        // UNORDERED   → result map has no meaningful ordering requirement.
        return Collections.unmodifiableSet(
                EnumSet.of(Characteristics.CONCURRENT, Characteristics.UNORDERED));
    }

    // -------------------------------------------------------------------------
    // Private helpers
    // -------------------------------------------------------------------------

    private static EventStats toStats(String id, EventAccumulator acc) {
        long count = acc.getCount();
        if (count == 0L) {
            // No valid events — produce a sentinel with neutral values.
            return new EventStats(id, 0L, 0L, 0L, Double.NaN);
        }
        return new EventStats(
                id,
                count,
                acc.getMinTimestamp(),
                acc.getMaxTimestamp(),
                acc.getMean()
        );
    }
}
