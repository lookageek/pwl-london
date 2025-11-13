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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class LambdaConsumerGroup {
    private static final String TOPIC = "temperature-sensor";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "lambda-group";
    private static final int NUM_CONSUMERS = 3;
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

    private static class ConsumerWorker implements Runnable {
        private final int consumerId;

        ConsumerWorker(int consumerId) {
            this.consumerId = consumerId;
        }

        @Override
        public void run() {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
            props.put(ConsumerConfig.CLIENT_ID_CONFIG, "lambda-consumer-" + consumerId);

            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
            consumer.subscribe(Collections.singletonList(TOPIC));

            LinkedList<TimestampedValue> window = new LinkedList<>();
            long lastPrintTime = System.currentTimeMillis();

            System.out.println("[CONSUMER] - [LAMBDA-" + consumerId + "] - Started consuming from topic: " + TOPIC);

            try {
                while (!Thread.currentThread().isInterrupted()) {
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
                            System.err.println("[CONSUMER] - [LAMBDA-" + consumerId + "] - Error processing message: " + e.getMessage());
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
                            System.out.printf("[CONSUMER] - [LAMBDA-" + consumerId + "] - timestamp=%d, window_size=%d, average=%.2f degree celsius%n",
                                    currentTime, window.size(), average);
                        }
                        lastPrintTime = currentTime;
                    }
                }
            } catch (Exception e) {
                System.err.println("[CONSUMER] - [LAMBDA-" + consumerId + "] - Error: " + e.getMessage());
            } finally {
                consumer.close();
                System.out.println("[CONSUMER] - [LAMBDA-" + consumerId + "] - Shutting down...");
            }
        }
    }

    public static void run() {
        ExecutorService executor = Executors.newFixedThreadPool(NUM_CONSUMERS);

        System.out.println("[CONSUMER-GROUP] - [LAMBDA] - Starting " + NUM_CONSUMERS + " consumers");

        for (int i = 1; i <= NUM_CONSUMERS; i++) {
            executor.submit(new ConsumerWorker(i));
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[CONSUMER-GROUP] - [LAMBDA] - Shutting down...");
            executor.shutdownNow();
        }));

        // Keep main thread alive
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            executor.shutdownNow();
        }
    }
}
