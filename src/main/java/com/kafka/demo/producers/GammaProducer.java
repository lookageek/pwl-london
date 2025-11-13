package com.kafka.demo.producers;

import com.kafka.demo.proto.SensorProto.SensorReading;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.util.Properties;
import java.util.Random;

public class GammaProducer {
    private static final String TOPIC = "wind-sensor";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final long INTERVAL_MS = 50;
    private static final double MIN_WIND_SPEED = 0.0;
    private static final double MAX_WIND_SPEED = 60.0;
    private static final String UNIT = "km/h";

    public static void run() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "gamma-producer");

        KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props);
        Random random = new Random();

        System.out.println("[PRODUCER] - [GAMMA] - Started producing to topic: " + TOPIC);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[PRODUCER] - [GAMMA] - Shutting down...");
            producer.close();
        }));

        try {
            while (true) {
                long timestamp = System.currentTimeMillis();
                double windSpeed = MIN_WIND_SPEED + (MAX_WIND_SPEED - MIN_WIND_SPEED) * random.nextDouble();

                SensorReading reading = SensorReading.newBuilder()
                        .setTimestamp(timestamp)
                        .setValue(windSpeed)
                        .setUnit(UNIT)
                        .build();

                ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, reading.toByteArray());

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("[PRODUCER] - [GAMMA] - Error sending message: " + exception.getMessage());
                    } else {
                        System.out.printf("[PRODUCER] - [GAMMA] - Sent: timestamp=%d, value=%.2f %s, partition=%d%n",
                                timestamp, windSpeed, UNIT, metadata.partition());
                    }
                });

                Thread.sleep(INTERVAL_MS);
            }
        } catch (InterruptedException e) {
            System.out.println("[PRODUCER] - [GAMMA] - Interrupted");
        } finally {
            producer.close();
        }
    }
}
