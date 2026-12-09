package com.gonzalobalay.kafkalab.consumer;

import com.gonzalobalay.kafkalab.event.BookingCancelled;
import com.gonzalobalay.kafkalab.event.BookingCreated;
import com.gonzalobalay.kafkalab.event.BookingEvent;
import com.gonzalobalay.kafkalab.event.EventJson;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class BookingConsumer implements Runnable {

    public static final String TOPIC = "booking-events";

    private static final Logger log = LoggerFactory.getLogger(BookingConsumer.class);

    private final KafkaConsumer<String, String> consumer;

    public BookingConsumer(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);   // we commit after processing
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // new group reads from the start
        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(TOPIC));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    BookingEvent event = EventJson.MAPPER.readValue(record.value(), BookingEvent.class);
                    handle(event, record);
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            log.info("Shutting down consumer");
        } finally {
            consumer.close();
        }
    }

    /** The only KafkaConsumer method that is safe to call from another thread. */
    public void shutdown() {
        consumer.wakeup();
    }

    private void handle(BookingEvent event, ConsumerRecord<String, String> record) {
        String description = switch (event) {
            case BookingCreated created -> "created %s for %d attendees".formatted(created.bookingId(), created.attendees());
            case BookingCancelled cancelled -> "cancelled %s".formatted(cancelled.bookingId());
        };
        log.info("partition {} offset {} room={} {}", record.partition(), record.offset(), event.roomId(), description);
    }
}