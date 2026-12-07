package com.gonzalobalay.kafkalab;

import com.gonzalobalay.kafkalab.event.BookingCancelled;
import com.gonzalobalay.kafkalab.event.BookingCreated;
import com.gonzalobalay.kafkalab.event.BookingEvent;
import com.gonzalobalay.kafkalab.event.EventJson;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

public class KafkaApp {
    public static void main(String[] args) {
        BookingCreated bookingCreated = BookingCreated.of(UUID.randomUUID(), "room-1", Instant.now(), Instant.now().plus(1, ChronoUnit.HOURS), 1);

        String bookingEventJson = EventJson.MAPPER.writeValueAsString(bookingCreated);

        System.out.println(bookingEventJson);

        BookingEvent bookingEvent = EventJson.MAPPER.readValue(bookingEventJson, BookingEvent.class);

        System.out.println(bookingEvent.getClass().getSimpleName());
    }
}
