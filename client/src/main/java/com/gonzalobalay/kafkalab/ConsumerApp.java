package com.gonzalobalay.kafkalab;

import com.gonzalobalay.kafkalab.consumer.BookingConsumer;

public class ConsumerApp {
    public static void main(String[] args) {
        BookingConsumer consumer = new BookingConsumer("localhost:19092,localhost:29092,localhost:39092", "booking-audit");
        Thread mainThread = Thread.currentThread();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.shutdown();
            try {
                mainThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        consumer.run();
    }
}
