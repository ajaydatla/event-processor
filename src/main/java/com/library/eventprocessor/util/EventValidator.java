package com.library.eventprocessor.util;

import com.library.eventprocessor.model.Event;


public final class EventValidator {

    private EventValidator() {
        // utility class — not instantiable
    }


    public static boolean isValid(Event event) {
        if (event == null) {
            return false;
        }
        double v = event.value();
        // Double.isNaN already handles the NaN case; the second guard handles -0.0 and negatives.
        return !Double.isNaN(v) && v >= 0.0;
    }
}
