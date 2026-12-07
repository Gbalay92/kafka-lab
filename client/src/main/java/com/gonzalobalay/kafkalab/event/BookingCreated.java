package com.gonzalobalay.kafkalab.event;

import java.time.Instant;
import java.util.UUID;

public record BookingCreated(
        UUID eventId,
        Instant occurredAt,
        int schemaVersion,
        UUID bookingId,
        String roomId,
        Instant start,
        Instant end,
        int attendees
) implements BookingEvent {

    public static BookingCreated of(UUID bookingId, String roomId, Instant start, Instant end, int attendees) {
        return new BookingCreated(UUID.randomUUID(), Instant.now(), 1, bookingId, roomId, start, end, attendees);
    }
}