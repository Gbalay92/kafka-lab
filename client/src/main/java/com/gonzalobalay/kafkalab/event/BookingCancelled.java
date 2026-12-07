package com.gonzalobalay.kafkalab.event;

import java.time.Instant;
import java.util.UUID;

public record BookingCancelled(
        UUID eventId,
        Instant occurredAt,
        int schemaVersion,
        UUID bookingId,
        String roomId
) implements BookingEvent {

    public static BookingCancelled of(UUID bookingId, String roomId) {
        return new BookingCancelled(UUID.randomUUID(), Instant.now(), 1, bookingId, roomId);
    }

}
