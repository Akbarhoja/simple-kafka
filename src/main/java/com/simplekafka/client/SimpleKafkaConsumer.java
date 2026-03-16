package com.simplekafka.client;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

public class SimpleKafkaConsumer {

    private static final Logger LOGGER =
            Logger.getLogger(SimpleKafkaConsumer.class.getName());

    private static final int MAX_BYTES = 1024 * 1024;
    private static final int POLL_INTERVAL_MS = 1000;

    private final SimpleKafkaClient client;
    private final String topic;
    private final int partition;

    private long currentOffset;
    private Thread consumerThread;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public SimpleKafkaConsumer(String bootstrapBroker,
                               int bootstrapPort,
                               String topic,
                               int partition) {
        this.client = new SimpleKafkaClient(bootstrapBroker, bootstrapPort);
        this.topic = topic;
        this.partition = partition;
        this.currentOffset = 0;
    }

    public void initialize() throws IOException {
        client.initialize();
    }

    public List<byte[]> poll() throws IOException {
        List<byte[]> messages =
                client.fetch(topic, partition, currentOffset, MAX_BYTES);

        if (!messages.isEmpty()) {
            currentOffset += messages.size();
        }

        return messages;
    }

    public void startConsuming(MessageHandler handler) {
        if (running.compareAndSet(false, true)) {
            consumerThread = new Thread(() -> {
                try {
                    while (running.get()) {
                        List<byte[]> messages = poll();

                        for (int i = 0; i < messages.size(); i++) {
                            long offset = currentOffset - messages.size() + i;
                            handler.handle(messages.get(i), offset);
                        }

                        if (messages.isEmpty()) {
                            Thread.sleep(POLL_INTERVAL_MS);
                        }
                    }
                } catch (Exception e) {
                    LOGGER.severe("Consumer error: " + e.getMessage());
                } finally {
                    running.set(false);
                }
            });

            consumerThread.setDaemon(true);
            consumerThread.start();
            LOGGER.info("Started consuming topic: " + topic);
        }
    }

    public void stopConsuming() {
        if (running.compareAndSet(true, false)) {
            if (consumerThread != null) {
                consumerThread.interrupt();
            }
            LOGGER.info("Stopped consumer");
        }
    }

    public void seek(long offset) {
        this.currentOffset = offset;
    }

    public long getCurrentOffset() {
        return currentOffset;
    }

    public interface MessageHandler {
        void handle(byte[] message, long offset);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.out.println("Usage: SimpleKafkaConsumer <host> <port> <topic> <partition>");
            return;
        }

        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String topic = args[2];
        int partition = Integer.parseInt(args[3]);

        SimpleKafkaConsumer consumer = new SimpleKafkaConsumer(host, port, topic, partition);
        consumer.initialize();

        while (true) {
            List<byte[]> messages = consumer.poll();

            for (int i = 0; i < messages.size(); i++) {
                long offset = consumer.getCurrentOffset() - messages.size() + i;
                System.out.println("Received at offset " + offset + ": " + new String(messages.get(i), StandardCharsets.UTF_8));
            }

            if (messages.isEmpty()) {
                Thread.sleep(1000);
            }
        }
    }
}