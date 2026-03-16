package com.simplekafka.client;

import com.simplekafka.broker.Protocol;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class SimpleKafkaClient {

    private final String bootstrapBroker;
    private final int bootstrapPort;

    private final Map<String, TopicMetadata> topicMetadata;

    public SimpleKafkaClient(String bootstrapBroker, int bootstrapPort) {
        this.bootstrapBroker = bootstrapBroker;
        this.bootstrapPort = bootstrapPort;
        this.topicMetadata = new ConcurrentHashMap<>();
    }

    public void initialize() throws IOException {
        refreshMetadata();
    }

    /**
     * Fetch cluster metadata from broker
     */
    public void refreshMetadata() throws IOException {

        try (SocketChannel channel = connect()) {

            ByteBuffer request = Protocol.encodeMetadataRequest();

            channel.write(request);

            ByteBuffer responseBuffer = ByteBuffer.allocate(4096);

            channel.read(responseBuffer);

            responseBuffer.flip();

            Protocol.MetadataResult result = Protocol.decodeMetadataResponse(responseBuffer);

            if (result.hasError()) {
                throw new IOException(result.getError());
            }

            for (Protocol.TopicMetadata topic : result.getTopics()) {

                TopicMetadata meta = new TopicMetadata(topic.getTopicName());

                for (Protocol.PartitionMetadata partition : topic.getPartitions()) {

                    meta.partitions.put(partition.getPartitionId(),
                            partition.getLeaderId());
                }

                topicMetadata.put(meta.topicName, meta);
            }
        }
    }

    /**
     * Send message to broker
     */
    public long send(String topic, int partition, byte[] message) throws IOException {

        try (SocketChannel channel = connect()) {

            ByteBuffer request =
                    Protocol.encodeProduceRequest(topic, partition, message);

            channel.write(request);

            ByteBuffer responseBuffer = ByteBuffer.allocate(1024);

            channel.read(responseBuffer);

            responseBuffer.flip();

            Protocol.ProduceResult result =
                    Protocol.decodeProduceResponse(responseBuffer);

            if (result.hasError()) {
                throw new IOException(result.getError());
            }

            return result.getOffset();
        }
    }

    /**
     * Fetch messages
     */
    public List<byte[]> fetch(String topic,
                              int partition,
                              long offset,
                              int maxBytes) throws IOException {

        try (SocketChannel channel = connect()) {

            ByteBuffer request =
                    Protocol.encodeFetchRequest(topic, partition, offset, maxBytes);

            channel.write(request);

            ByteBuffer responseBuffer = ByteBuffer.allocate(8192);

            channel.read(responseBuffer);

            responseBuffer.flip();

            Protocol.FetchResult result =
                    Protocol.decodeFetchResponse(responseBuffer);

            if (result.hasError()) {
                throw new IOException(result.getError());
            }

            return result.getMessages();
        }
    }

    /**
     * Connect to broker
     */
    private SocketChannel connect() throws IOException {

        SocketChannel channel = SocketChannel.open();

        channel.connect(new InetSocketAddress(bootstrapBroker, bootstrapPort));

        channel.configureBlocking(true);

        return channel;
    }

    /**
     * Topic metadata container
     */
    private static class TopicMetadata {

        String topicName;

        Map<Integer, Integer> partitions;

        TopicMetadata(String topicName) {
            this.topicName = topicName;
            this.partitions = new HashMap<>();
        }
    }
}