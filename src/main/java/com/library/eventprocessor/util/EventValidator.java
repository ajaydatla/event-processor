package com.library.eventprocessor.util;

import com.library.eventprocessor.model.Event;

/**
 * Stateless helper that encapsulates the validity rules for a single {@link Event}.
 *
 * <p>Keeping validation logic isolated makes it trivial to evolve the rules (e.g. adding
 * an upper-bound check) without touching the aggregation pipeline.
 */
public final class EventValidator {

    private EventValidator() {
        // utility class — not instantiable
    }

    /**
     * Returns {@code true} if the event should be included in aggregation.
     *
     * <p>An event is considered <em>invalid</em> when:
     * <ul>
     *   <li>the event reference itself is {@code null}</li>
     *   <li>{@code value} is {@link Double#NaN}</li>
     *   <li>{@code value} is strictly negative</li>
     * </ul>
     *
     * @param event the event to inspect (may be null)
     * @return {@code true} iff the event is valid
     */
    public static boolean isValid(Event event) {
        if (event == null) {
            return false;
        }
        double v = event.value();
        // Double.isNaN already handles the NaN case; the second guard handles -0.0 and negatives.
        return !Double.isNaN(v) && v >= 0.0;
    }
}
