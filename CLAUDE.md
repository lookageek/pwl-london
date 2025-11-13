# Kafka Demo Setup

## Overview
This project sets up a Kafka cluster demo for a paper club presentation on Kafka's original paper. The setup includes 3 Kafka brokers running in KRaft mode (no Zookeeper) with a web UI for visualization.

## Architecture
- **3 Kafka Brokers**: Running in KRaft mode for consensus (eliminates Zookeeper dependency)
- **Dual Listeners**: Each broker has both internal (container) and external (host) listeners
- **Topics**: 2 sample topics for weather sensor data demo
- **Web UI**: Kafka UI for visual monitoring and topic management

## Current Setup

### Brokers
- **kafka-1**: Port 9092, Node ID 1
- **kafka-2**: Port 9093, Node ID 2
- **kafka-3**: Port 9094, Node ID 3

### Topics Created
- **wind-sensor**: 6 partitions, replication factor 3
- **temperature-sensor**: 6 partitions, replication factor 3

### Networking
Each broker has dual listeners:
- **PLAINTEXT**: For inter-container communication (kafka-1:29092, etc.)
- **PLAINTEXT_HOST**: For external access (localhost:9092, 9093, 9094)

## Files

### docker-compose.yml
Complete Docker Compose setup with:
- 3 Kafka brokers in KRaft mode
- Kafka UI on port 8080
- Proper listener configuration for both internal and external access

## Commands Used

### Start the Cluster
```bash
docker-compose up -d
```

### Check Status
```bash
docker-compose ps
```

### Create Topics
```bash
# Wind sensor topic
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic wind-sensor --partitions 6 --replication-factor 3

# Temperature sensor topic
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic temperature-sensor --partitions 6 --replication-factor 3
```

### List Topics
```bash
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list
```

### Stop the Cluster
```bash
docker-compose down
```

### Stop and Remove Data
```bash
docker-compose down -v
```

## Access Points

### Kafka UI
- **URL**: http://localhost:8080
- **Shows**: Brokers, topics, partitions, consumer groups
- **Use for**: Visual demonstration of partition distribution and replication

### Kafka Brokers (External Access)
- **Broker 1**: localhost:9092
- **Broker 2**: localhost:9093
- **Broker 3**: localhost:9094

## Demo Concepts from Kafka Paper

### Partition Distribution
With 6 partitions across 3 brokers:
- **Broker 1**: Partitions 0, 3
- **Broker 2**: Partitions 1, 4
- **Broker 3**: Partitions 2, 5

### Replication Factor 3
Each partition has 3 replicas (1 leader + 2 followers):
- **Partition 0**: Leader on Broker 1, Replicas on Brokers 2, 3
- **Partition 1**: Leader on Broker 2, Replicas on Brokers 1, 3
- **Partition 2**: Leader on Broker 3, Replicas on Brokers 1, 2
- etc.

### Key Features Demonstrated
- **No Zookeeper**: Uses KRaft for metadata management
- **Fault Tolerance**: Can lose 1-2 brokers and still function
- **Load Distribution**: Partitions spread evenly across brokers
- **Leader Election**: Each partition has one leader handling reads/writes

## Troubleshooting

### If Kafka UI shows empty brokers
1. Check container logs: `docker-compose logs kafka-ui`
2. Verify brokers are running: `docker-compose ps`
3. Restart UI: `docker-compose restart kafka-ui`

### If topics can't be created
1. Check broker logs: `docker-compose logs kafka-1`
2. Verify broker connectivity: Use internal hostnames (kafka-1:29092)
3. Wait for cluster formation (can take 30-60 seconds)

### Container networking issues
- Kafka UI connects via internal hostnames (kafka-1:29092, etc.)
- External clients connect via localhost:9092, 9093, 9094
- Each broker advertises different listeners for internal vs external access

## Resource Usage
On M1 Mac with 16GB RAM:
- **3 Kafka brokers**: ~3GB RAM
- **Kafka UI**: ~500MB RAM
- **Total**: ~4GB RAM (comfortable for 16GB system)

## Java Producers and Consumers

### Project Structure
```
kafka-talk/
├── build.gradle              # Gradle build configuration
├── settings.gradle            # Gradle settings
├── src/main/
│   ├── proto/
│   │   └── sensor.proto      # Protobuf schema
│   └── java/
│       └── com/kafka/demo/
│           ├── Main.java     # Entry point
│           ├── producers/
│           │   ├── BetaProducer.java
│           │   ├── GammaProducer.java
│           │   └── EpsilonProducer.java
│           └── consumers/
│               ├── OmicronConsumer.java
│               ├── LambdaConsumerGroup.java
│               └── KappaConsumer.java
└── build/libs/
    └── kafka-demo.jar        # Built executable JAR
```

### Producers

**Beta Producer**
- Topic: wind-sensor
- Interval: 250ms
- Range: 0-60 km/h
- Command: `java -jar build/libs/kafka-demo.jar Beta`

**Gamma Producer**
- Topic: wind-sensor
- Interval: 500ms
- Range: 0-60 km/h
- Command: `java -jar build/libs/kafka-demo.jar Gamma`

**Epsilon Producer**
- Topic: temperature-sensor
- Interval: 250ms
- Range: -10 to 40 degree celsius
- Command: `java -jar build/libs/kafka-demo.jar Epsilon`

### Consumers

**Omicron Consumer**
- Topic: wind-sensor
- Consumer Group: omicron-group
- Instances: 2 (run separately)
- Processing Rate: 300ms/message
- Window: 120 seconds
- Output: Prints average every 2 seconds with consumer ID and timestamp
- Command: `java -jar build/libs/kafka-demo.jar Omicron` (run twice in separate terminals)

**Lambda Consumer Group**
- Topic: temperature-sensor
- Consumer Group: lambda-group
- Instances: 3 (spawned together)
- Processing Rate: 200ms/message
- Window: 240 seconds
- Output: Prints average every 2 seconds with consumer ID and timestamp
- Command: `java -jar build/libs/kafka-demo.jar Lambda`

**Kappa Consumer**
- Topic: wind-sensor
- Consumer Group: kappa-group
- Instances: 1
- Processing Rate: 250ms/message
- Output: Saves to wind-sensor-archive.json in JSON-lines format
- Command: `java -jar build/libs/kafka-demo.jar Kappa`

### Protobuf Schema

```protobuf
message SensorReading {
  int64 timestamp = 1;   // Epoch time in milliseconds
  double value = 2;      // Sensor value (wind speed or temperature)
  string unit = 3;       // Unit (km/h or degree celsius)
}
```

### Building the JAR

```bash
./gradlew clean build
```

JAR location: `build/libs/kafka-demo.jar`

### Demo Workflow

1. **Start Kafka Cluster**
   ```bash
   docker-compose up -d
   ```

2. **Create Topics**
   ```bash
   docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic wind-sensor --partitions 6 --replication-factor 3
   docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic temperature-sensor --partitions 6 --replication-factor 3
   ```

3. **Start Producers** (in separate terminals)
   ```bash
   java -jar build/libs/kafka-demo.jar Beta
   java -jar build/libs/kafka-demo.jar Gamma
   java -jar build/libs/kafka-demo.jar Epsilon
   ```

4. **Start Consumers** (in separate terminals)
   ```bash
   # Omicron - Terminal 1
   java -jar build/libs/kafka-demo.jar Omicron

   # Omicron - Terminal 2
   java -jar build/libs/kafka-demo.jar Omicron

   # Lambda
   java -jar build/libs/kafka-demo.jar Lambda

   # Kappa
   java -jar build/libs/kafka-demo.jar Kappa
   ```

5. **Monitor**
   - Open http://localhost:8080 for Kafka UI
   - Watch real-time partition assignment
   - View consumer group lag
   - Check wind-sensor-archive.json for archived data

### Log Format

All components use structured logging with square brackets:
```
[PRODUCER] - [BETA] - Sent: timestamp=1699123456789, value=45.32 km/h, partition=2
[CONSUMER] - [OMICRON-abc123] - timestamp=1699123456789, window_size=120, average=42.15 km/h
[CONSUMER] - [LAMBDA-1] - timestamp=1699123456789, window_size=240, average=15.23 degree celsius
[CONSUMER] - [KAPPA] - Archived: timestamp=1699123456789, value=38.67 km/h
```

### Key Demonstrations

1. **Partition Distribution**: Multiple producers writing to same topic, messages distributed across partitions
2. **Consumer Groups**: Omicron shows horizontal scaling with 2 consumers, Lambda shows 3 consumers in one group
3. **Message Processing**: Different processing rates per consumer
4. **Windowed Aggregation**: Time-based window averages
5. **Data Persistence**: Kappa consumer archiving to JSON file
6. **Load Balancing**: Watch partitions get assigned to different consumers in Kafka UI