package com.library.eventprocessor.model;


public record Event(String id, long timestamp, double value) {


    public Event {
        if (id == null) {
            throw new IllegalArgumentException("Event id must not be null");
        }
    }
}
