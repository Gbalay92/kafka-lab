package com.gonzalobalay.kafkalab.event;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.time.Instant;
import java.util.UUID;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "eventType")
@JsonSubTypes({
        @JsonSubTypes.Type(value = BookingCreated.class, name = "BookingCreated"),
        @JsonSubTypes.Type(value = BookingCancelled.class, name = "BookingCancelled")
})
public sealed interface BookingEvent permits BookingCreated, BookingCancelled {
    UUID eventId();
    Instant occurredAt();
    int schemaVersion();
    UUID bookingId();
    String roomId();   // partition key
}