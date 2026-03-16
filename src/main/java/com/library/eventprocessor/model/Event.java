package com.library.eventprocessor.model;

/**
 * Represents a single domain event.
 *
 * <p>An event is uniquely identified by the combination of {@code id} and {@code timestamp}.
 * Events with the same id+timestamp pair are considered duplicates.
 *
 * @param id        the entity identifier; must not be null
 * @param timestamp epoch milliseconds
 * @param value     the numeric value to aggregate; NaN or negative values are treated as invalid
 */
public record Event(String id, long timestamp, double value) {

    /**
     * Compact canonical constructor — enforces non-null id at construction time.
     */
    public Event {
        if (id == null) {
            throw new IllegalArgumentException("Event id must not be null");
        }
    }
}
