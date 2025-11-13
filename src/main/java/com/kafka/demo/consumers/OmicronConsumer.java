package com.kafka.demo.consumers;

import com.kafka.demo.proto.SensorProto.SensorReading;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedList;
import java.util.Properties;
import java.util.UUID;

public class OmicronConsumer {
    private static final String TOPIC = "wind-sensor";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "omicron-group";
    private static final long PROCESSING_DELAY_MS = 1;
    private static final long WINDOW_SIZE_MS = 30_000; // 30 seconds
    private static final long PRINT_INTERVAL_MS = 2_000; // 2 seconds

    private static class TimestampedValue {
        final long timestamp;
        final double value;

        TimestampedValue(long timestamp, double value) {
            this.timestamp = timestamp;
            this.value = value;
        }
    }

    public static void run() {
        String consumerId = UUID.randomUUID().toString().substring(0, 8);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "omicron-consumer-" + consumerId);

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        LinkedList<TimestampedValue> window = new LinkedList<>();
        long lastPrintTime = System.currentTimeMillis();

        System.out.println("[CONSUMER] - [OMICRON-" + consumerId + "] - Started consuming from topic: " + TOPIC);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[CONSUMER] - [OMICRON-" + consumerId + "] - Shutting down...");
            consumer.close();
        }));

        try {
            while (true) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(10));

                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        SensorReading reading = SensorReading.parseFrom(record.value());
                        long currentTime = System.currentTimeMillis();

                        // Add to window
                        window.add(new TimestampedValue(reading.getTimestamp(), reading.getValue()));

                        // Remove old entries outside the window
                        while (!window.isEmpty() && (currentTime - window.getFirst().timestamp) > WINDOW_SIZE_MS) {
                            window.removeFirst();
                        }

                        // Process delay
                        Thread.sleep(PROCESSING_DELAY_MS);

                    } catch (Exception e) {
                        System.err.println("[CONSUMER] - [OMICRON-" + consumerId + "] - Error processing message: " + e.getMessage());
                    }
                }

                // Print average every 2 seconds
                long currentTime = System.currentTimeMillis();
                if (currentTime - lastPrintTime >= PRINT_INTERVAL_MS) {
                    if (!window.isEmpty()) {
                        double sum = 0;
                        for (TimestampedValue tv : window) {
                            sum += tv.value;
                        }
                        double average = sum / window.size();
                        System.out.printf("[CONSUMER] - [OMICRON-" + consumerId + "] - timestamp=%d, window_size=%d, average=%.2f km/h%n",
                                currentTime, window.size(), average);
                    }
                    lastPrintTime = currentTime;
                }
            }
        } catch (Exception e) {
            System.err.println("[CONSUMER] - [OMICRON-" + consumerId + "] - Error: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}
