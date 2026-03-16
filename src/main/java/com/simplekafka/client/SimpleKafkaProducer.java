package com.simplekafka.client;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Random;

public class SimpleKafkaProducer {

    private final SimpleKafkaClient client;
    private final String topic;
    private final Random random;

    public SimpleKafkaProducer(String bootstrapBroker, int bootstrapPort, String topic) {
        this.client = new SimpleKafkaClient(bootstrapBroker, bootstrapPort);
        this.topic = topic;
        this.random = new Random();
    }

    public void initialize() throws IOException {
        client.initialize();
    }

    public long send(String message) throws IOException {
        int partition = 0; // for now use partition 0
        return send(message, partition);
    }

    public long send(String message, int partition) throws IOException {
        byte[] data = message.getBytes(StandardCharsets.UTF_8);
        return client.send(topic, partition, data);
    }

    public void close() {
        // no-op for now
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("Usage: SimpleKafkaProducer <host> <port> <topic>");
            return;
        }

        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String topic = args[2];

        SimpleKafkaClient client = new SimpleKafkaClient(host, port);
        client.initialize();

        try {
            client.send(topic, 0, "test-message".getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            System.out.println("Topic may not exist yet. Make sure it is created first.");
        }

        SimpleKafkaProducer producer = new SimpleKafkaProducer(host, port, topic);
        producer.initialize();

        for (int i = 1; i <= 10; i++) {
            String message = "message-" + i;
            long offset = producer.send(message, 0);
            System.out.println("Sent: " + message + " at offset " + offset);
        }

        producer.close();
    }
}