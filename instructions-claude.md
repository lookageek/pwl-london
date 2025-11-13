lets write producers and consumers for both the topics - wind-sensor and temperature-sensor

Use Java, and each producer & consumer should be separately runnable from the CLI via java jar command.

the producers will use google protobuf format to send a message that contains three fields and consumers will deserialize it
The fields for protobuf are
- timestamp - long int representing epoch time
- value - double value
- unit - string - see below for values

## Producer

Each producer's definition is provided below and producers should produce random values in the specification given per producer

wind-sensor will have two producers feeding data to it

- Beta
  produces message every 20 ms on wind speed
  unit - km/h

- Gamma
  produces message every 50 ms on wind speed
  unit - km/h

temperature-sensor will have one producer feeding data to it

- Epsilon
  produces message every 25 ms on temperature
  unit - degree celsius

## Consumer

We will use consumer groups with varying consumers within them, each consumer group should be runnable together as a unit from CLI

- Omicron
  group of 2 consumers
  reads from wind-sensor at the rate of 300ms/message/client
  maintains and prints 30 second window's average per client, prints this average every 2 seconds to CLI
  does not use kafka-streams but regular java kafka client

- Lambda
  group of 3 consumers
  reads from temperature-sensor at the rate of 200ms/message/client
  maintains and prints 30 second window's average per client, prints this average every 2 seconds to CLI
  does not use kafka-streams but regular java kafka client

- Kappa
  group of 1 consumer
  reads from wind-sensor at the rate of 250ms/message/client
  saves values to a file wind-sensor-archive.json in JSON-lines format
  does not use kafka-streams
