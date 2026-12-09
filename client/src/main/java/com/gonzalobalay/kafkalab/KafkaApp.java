package com.gonzalobalay.kafkalab;

import com.gonzalobalay.kafkalab.event.BookingCancelled;
import com.gonzalobalay.kafkalab.event.BookingCreated;
import com.gonzalobalay.kafkalab.event.BookingEvent;
import com.gonzalobalay.kafkalab.event.EventJson;
import com.gonzalobalay.kafkalab.producer.BookingProducer;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

public class KafkaApp {
    public static void main(String[] args) {
        Instant start = Instant.now().plus(1, ChronoUnit.DAYS);
        Instant end = start.plus(1, ChronoUnit.HOURS);
        UUID bookingA = UUID.randomUUID();

        try (BookingProducer producer = new BookingProducer("localhost:19092,localhost:29092,localhost:39092")) {
            producer.send(BookingCreated.of(bookingA, "room-1", start, end, 4));
            producer.send(BookingCreated.of(UUID.randomUUID(), "room-1", end, end.plus(1, ChronoUnit.HOURS), 2));
            producer.send(BookingCancelled.of(bookingA, "room-1"));
            producer.send(BookingCreated.of(UUID.randomUUID(), "room-2", start, end, 6));
            producer.send(BookingCreated.of(UUID.randomUUID(), "room-3", start, end, 3));
        }
    }
}
