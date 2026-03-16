# SimpleKafka – Distributed Event Streaming System

A simplified Kafka-like distributed messaging system implemented in Java.

## Features

- Distributed broker architecture
- Topic-based message streaming
- Partition-based log storage
- Binary wire protocol using ByteBuffer
- ZooKeeper-based broker coordination
- Producer and Consumer APIs
- Disk-backed message persistence

## Architecture

Producer → Broker → Partition Log → Consumer

Brokers coordinate using ZooKeeper for:
- broker registration
- controller election
- cluster metadata

## Technologies

Java  
Maven  
ZooKeeper  
Java NIO  
Concurrent Programming  

## Running the System

1. Start ZooKeeper
2. Start multiple brokers
3. Produce messages
4. Consume messages

Example:


java -cp target/simple-kafka-1.0-SNAPSHOT.jar com.simplekafka.broker.SimpleKafkaBroker 1 localhost 9091 2181


## Learning Goal

This project was built to understand how distributed messaging systems like Apache Kafka work internally.
