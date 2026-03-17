package com.library.eventprocessor.aggregator;

import com.library.eventprocessor.model.Event;
import com.library.eventprocessor.model.EventStats;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

public final class EventStreamAggregator {

    private EventStreamAggregator() {
    }

    public static Map<String, EventStats> aggregate(Stream<Event> events) {
        Objects.requireNonNull(events, "events stream must not be null");

        try (events) {
            return events.collect(EventStatsCollector.INSTANCE);
        }
    }
}
