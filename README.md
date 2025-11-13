# Kafka Demo - Producers and Consumers

Java-based Kafka producers and consumers for demonstrating Kafka's messaging capabilities with weather sensor data.

## Prerequisites

- Java 21
- Kafka cluster running (see docker-compose.yml)
- Topics created: `wind-sensor` and `temperature-sensor`

## Building

```bash
./gradlew clean build
```

The JAR file will be created at `build/libs/kafka-demo.jar`

## Running

### Start Kafka Cluster

```bash
docker-compose up -d
```

### Create Topics

```bash
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic wind-sensor --partitions 6 --replication-factor 3
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic temperature-sensor --partitions 6 --replication-factor 3
```

### Producers

**Beta Producer** - Wind sensor (250ms interval, 0-60 km/h):
```bash
java -jar build/libs/kafka-demo.jar Beta
```

**Gamma Producer** - Wind sensor (500ms interval, 0-60 km/h):
```bash
java -jar build/libs/kafka-demo.jar Gamma
```

**Epsilon Producer** - Temperature sensor (250ms interval, -10 to 40°C):
```bash
java -jar build/libs/kafka-demo.jar Epsilon
```

### Consumers

**Omicron Consumer** - Wind sensor consumer (120s window, prints average every 2s):
Run 2 instances in separate terminals:
```bash
# Terminal 1
java -jar build/libs/kafka-demo.jar Omicron

# Terminal 2
java -jar build/libs/kafka-demo.jar Omicron
```

**Lambda Consumer Group** - Temperature sensor consumer (3 consumers, 240s window, prints average every 2s):
```bash
java -jar build/libs/kafka-demo.jar Lambda
```

**Kappa Consumer** - Wind sensor archiver (saves to wind-sensor-archive.json):
```bash
java -jar build/libs/kafka-demo.jar Kappa
```

## Demo Workflow

1. Start the Kafka cluster
2. Create topics
3. Start producers (Beta, Gamma, Epsilon) in separate terminals
4. Start consumers (2x Omicron, Lambda, Kappa) in separate terminals
5. Observe real-time message flow in Kafka UI at http://localhost:8080
6. Watch consumer logs showing windowed averages and archiving

## Data Format

All messages use Protocol Buffers with the following schema:
```protobuf
message SensorReading {
  int64 timestamp = 1;   // Epoch time in milliseconds
  double value = 2;      // Sensor value
  string unit = 3;       // Unit (km/h or degree celsius)
}
```

## Consumer Groups

- **omicron-group**: 2 consumers reading from wind-sensor
- **lambda-group**: 3 consumers reading from temperature-sensor
- **kappa-group**: 1 consumer archiving from wind-sensor

## Log Format

All components use structured logging:
```
[PRODUCER/CONSUMER] - [NAME] - message details
```

Examples:
```
[PRODUCER] - [BETA] - Sent: timestamp=1699123456789, value=45.32 km/h, partition=2
[CONSUMER] - [OMICRON-abc123] - timestamp=1699123456789, window_size=120, average=42.15 km/h
[CONSUMER] - [LAMBDA-1] - timestamp=1699123456789, window_size=240, average=15.23 degree celsius
[CONSUMER] - [KAPPA] - Archived: timestamp=1699123456789, value=38.67 km/h
```

## Stopping

Press Ctrl+C in each terminal to gracefully shutdown producers and consumers.

Stop Kafka cluster:
```bash
docker-compose down
```
