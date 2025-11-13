package com.kafka.demo.consumers;

import com.google.gson.Gson;
import com.kafka.demo.proto.SensorProto.SensorReading;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

public class KappaConsumer {
    private static final String TOPIC = "wind-sensor";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "kappa-group";
    private static final long PROCESSING_DELAY_MS = 1;
    private static final String OUTPUT_FILE = "wind-sensor-archive.json";

    public static void run() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "kappa-consumer");

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        Gson gson = new Gson();
        BufferedWriter writer = null;

        try {
            writer = new BufferedWriter(new FileWriter(OUTPUT_FILE, true));
            System.out.println("[CONSUMER] - [KAPPA] - Started consuming from topic: " + TOPIC);
            System.out.println("[CONSUMER] - [KAPPA] - Writing to file: " + OUTPUT_FILE);

            BufferedWriter finalWriter = writer;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("[CONSUMER] - [KAPPA] - Shutting down...");
                try {
                    if (finalWriter != null) {
                        finalWriter.close();
                    }
                } catch (IOException e) {
                    System.err.println("[CONSUMER] - [KAPPA] - Error closing file: " + e.getMessage());
                }
                consumer.close();
            }));

            while (true) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(10));

                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        SensorReading reading = SensorReading.parseFrom(record.value());

                        // Create JSON object
                        Map<String, Object> jsonObject = new HashMap<>();
                        jsonObject.put("timestamp", reading.getTimestamp());
                        jsonObject.put("value", reading.getValue());
                        jsonObject.put("unit", reading.getUnit());

                        // Write to file
                        String jsonLine = gson.toJson(jsonObject);
                        writer.write(jsonLine);
                        writer.newLine();
                        writer.flush();

                        System.out.printf("[CONSUMER] - [KAPPA] - Archived: timestamp=%d, value=%.2f %s%n",
                                reading.getTimestamp(), reading.getValue(), reading.getUnit());

                        // Process delay
                        Thread.sleep(PROCESSING_DELAY_MS);

                    } catch (Exception e) {
                        System.err.println("[CONSUMER] - [KAPPA] - Error processing message: " + e.getMessage());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("[CONSUMER] - [KAPPA] - Error opening file: " + e.getMessage());
        } finally {
            try {
                if (writer != null) {
                    writer.close();
                }
            } catch (IOException e) {
                System.err.println("[CONSUMER] - [KAPPA] - Error closing file: " + e.getMessage());
            }
            consumer.close();
        }
    }
}
