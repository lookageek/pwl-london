package com.kafka.demo.producers;

import com.kafka.demo.proto.SensorProto.SensorReading;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.util.Properties;
import java.util.Random;

public class EpsilonProducer {
    private static final String TOPIC = "temperature-sensor";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final long INTERVAL_MS = 25;
    private static final double MIN_TEMPERATURE = -10.0;
    private static final double MAX_TEMPERATURE = 40.0;
    private static final String UNIT = "degree celsius";

    public static void run() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "epsilon-producer");

        KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props);
        Random random = new Random();

        System.out.println("[PRODUCER] - [EPSILON] - Started producing to topic: " + TOPIC);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[PRODUCER] - [EPSILON] - Shutting down...");
            producer.close();
        }));

        try {
            while (true) {
                long timestamp = System.currentTimeMillis();
                double temperature = MIN_TEMPERATURE + (MAX_TEMPERATURE - MIN_TEMPERATURE) * random.nextDouble();

                SensorReading reading = SensorReading.newBuilder()
                        .setTimestamp(timestamp)
                        .setValue(temperature)
                        .setUnit(UNIT)
                        .build();

                ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, reading.toByteArray());

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("[PRODUCER] - [EPSILON] - Error sending message: " + exception.getMessage());
                    } else {
                        System.out.printf("[PRODUCER] - [EPSILON] - Sent: timestamp=%d, value=%.2f %s, partition=%d%n",
                                timestamp, temperature, UNIT, metadata.partition());
                    }
                });

                Thread.sleep(INTERVAL_MS);
            }
        } catch (InterruptedException e) {
            System.out.println("[PRODUCER] - [EPSILON] - Interrupted");
        } finally {
            producer.close();
        }
    }
}
