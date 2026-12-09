package com.gonzalobalay.kafkalab.producer;

import com.gonzalobalay.kafkalab.event.BookingEvent;
import com.gonzalobalay.kafkalab.event.EventJson;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class BookingProducer implements AutoCloseable {

    public static final String TOPIC = "booking-events";

    private static final Logger log = LoggerFactory.getLogger(BookingProducer.class);

    private final KafkaProducer<String, String> producer;

    public BookingProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        this.producer = new KafkaProducer<>(props);
    }

    public void send(BookingEvent event) {
        String value = EventJson.MAPPER.writeValueAsString(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, event.roomId(), value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send {} {}", event.getClass().getSimpleName(), event.eventId(), exception);
            } else {
                log.info("{} room={} -> partition {} offset {}",
                        event.getClass().getSimpleName(), event.roomId(), metadata.partition(), metadata.offset());
            }
        });
    }

    @Override
    public void close() {
        producer.close();
    }
}