package com.simplekafka.broker;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Defines the binary wire protocol used by clients and brokers
 * to communicate in the SimpleKafka system.
 */
public class Protocol {

    // Client request types
    public static final byte PRODUCE = 0x01;
    public static final byte FETCH = 0x02;
    public static final byte METADATA = 0x03;
    public static final byte CREATE_TOPIC = 0x04;
    public static final byte REPLICATE = 0x05;
    public static final byte TOPIC_NOTIFICATION = 0x06;

    // Broker response types
    public static final byte PRODUCE_RESPONSE = 0x11;
    public static final byte FETCH_RESPONSE = 0x12;
    public static final byte METADATA_RESPONSE = 0x13;
    public static final byte CREATE_TOPIC_RESPONSE = 0x14;
    public static final byte ERROR_RESPONSE = 0x1F;

    /**
     * Encodes a request to produce a message to a topic partition.
     */
    public static ByteBuffer encodeProduceRequest(String topic, int partition, byte[] message) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

        int size =
                1 +                  // request type
                2 + topicBytes.length + // topic length + topic bytes
                4 +                  // partition
                4 + message.length;  // message length + message bytes

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(PRODUCE);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(partition);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a request to fetch messages from a topic partition.
     */
    public static ByteBuffer encodeFetchRequest(String topic, int partition, long offset, int maxBytes) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

        int size =
                1 +                  // request type
                2 + topicBytes.length + // topic length + topic bytes
                4 +                  // partition
                8 +                  // offset
                4;                   // maxBytes

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(FETCH);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxBytes);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a request to ask for cluster metadata.
     */
    public static ByteBuffer encodeMetadataRequest() {
        ByteBuffer buffer = ByteBuffer.allocate(1);
        buffer.put(METADATA);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a request to create a topic.
     */
    public static ByteBuffer encodeCreateTopicRequest(String topic, int numPartitions, short replicationFactor) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

        int size =
                1 +                  // request type
                2 + topicBytes.length + // topic length + topic bytes
                4 +                  // numPartitions
                2;                   // replicationFactor

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(CREATE_TOPIC);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(numPartitions);
        buffer.putShort(replicationFactor);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a broker-to-broker replication request.
     */
    public static ByteBuffer encodeReplicateRequest(String topic, int partition, long offset, byte[] message) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

        int size =
                1 +
                2 + topicBytes.length +
                4 +
                8 +
                4 + message.length;

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(REPLICATE);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a broker-to-broker topic notification.
     */
    public static ByteBuffer encodeTopicNotification(String topic) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);

        int size = 1 + 2 + topicBytes.length;

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(TOPIC_NOTIFICATION);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.flip();
        return buffer;
    }

    /**
     * Decodes a produce response.
     * Format:
     * [1 byte response type][8 bytes offset][1 byte success][optional error string]
     */
    public static ProduceResult decodeProduceResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != PRODUCE_RESPONSE) {
            return new ProduceResult(-1, "Invalid produce response type");
        }

        long offset = buffer.getLong();
        byte success = buffer.get();

        if (success == 1) {
            return new ProduceResult(offset, null);
        } else {
            String error = readString(buffer);
            return new ProduceResult(-1, error);
        }
    }

    /**
     * Decodes a fetch response.
     * Format:
     * [1 byte response type][1 byte success][int messageCount][messages...]
     * Each message:
     * [8 bytes offset][4 bytes length][message bytes]
     */
    public static FetchResult decodeFetchResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != FETCH_RESPONSE) {
            return new FetchResult(new ArrayList<>(), "Invalid fetch response type");
        }

        byte success = buffer.get();
        if (success != 1) {
            String error = readString(buffer);
            return new FetchResult(new ArrayList<>(), error);
        }

        int messageCount = buffer.getInt();
        List<byte[]> messages = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();

        for (int i = 0; i < messageCount; i++) {
            long offset = buffer.getLong();
            int messageLength = buffer.getInt();
            byte[] message = new byte[messageLength];
            buffer.get(message);

            offsets.add(offset);
            messages.add(message);
        }

        return new FetchResult(messages, offsets, null);
    }

    /**
     * Decodes a metadata response.
     */
    public static MetadataResult decodeMetadataResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != METADATA_RESPONSE) {
            return new MetadataResult(new ArrayList<>(), new ArrayList<>(), "Invalid metadata response type");
        }

        byte success = buffer.get();
        if (success != 1) {
            String error = readString(buffer);
            return new MetadataResult(new ArrayList<>(), new ArrayList<>(), error);
        }

        int brokerCount = buffer.getInt();
        List<BrokerInfo> brokers = new ArrayList<>();

        for (int i = 0; i < brokerCount; i++) {
            int id = buffer.getInt();
            String host = readString(buffer);
            int port = buffer.getInt();
            brokers.add(new BrokerInfo(id, host, port));
        }

        int topicCount = buffer.getInt();
        List<TopicMetadata> topics = new ArrayList<>();

        for (int i = 0; i < topicCount; i++) {
            String topicName = readString(buffer);
            int partitionCount = buffer.getInt();

            List<PartitionMetadata> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                int partitionId = buffer.getInt();
                int leaderId = buffer.getInt();

                int replicaCount = buffer.getInt();
                List<Integer> replicas = new ArrayList<>();
                for (int k = 0; k < replicaCount; k++) {
                    replicas.add(buffer.getInt());
                }

                partitions.add(new PartitionMetadata(partitionId, leaderId, replicas));
            }

            topics.add(new TopicMetadata(topicName, partitions));
        }

        return new MetadataResult(brokers, topics, null);
    }

    /**
     * Sends a standard error response through a socket channel.
     */
    public static void sendErrorResponse(SocketChannel channel, String errorMessage) throws IOException {
        byte[] errorBytes = errorMessage.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(1 + 2 + errorBytes.length);

        buffer.put(ERROR_RESPONSE);
        buffer.putShort((short) errorBytes.length);
        buffer.put(errorBytes);
        buffer.flip();

        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    /**
     * Helper method to read a UTF-8 string from a buffer.
     * Assumes the string is prefixed by a short length.
     */
    private static String readString(ByteBuffer buffer) {
        short length = buffer.getShort();
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Holds the result of a produce request.
     */
    public static class ProduceResult {
        private final long offset;
        private final String error;

        public ProduceResult(long offset, String error) {
            this.offset = offset;
            this.error = error;
        }

        public long getOffset() {
            return offset;
        }

        public String getError() {
            return error;
        }

        public boolean hasError() {
            return error != null;
        }
    }

    /**
     * Holds the result of a fetch request.
     */
    public static class FetchResult {
        private final List<byte[]> messages;
        private final List<Long> offsets;
        private final String error;

        public FetchResult(List<byte[]> messages, String error) {
            this(messages, new ArrayList<>(), error);
        }

        public FetchResult(List<byte[]> messages, List<Long> offsets, String error) {
            this.messages = messages;
            this.offsets = offsets;
            this.error = error;
        }

        public List<byte[]> getMessages() {
            return messages;
        }

        public List<Long> getOffsets() {
            return offsets;
        }

        public String getError() {
            return error;
        }

        public boolean hasError() {
            return error != null;
        }
    }

    /**
     * Holds the result of a metadata request.
     */
    public static class MetadataResult {
        private final List<BrokerInfo> brokers;
        private final List<TopicMetadata> topics;
        private final String error;

        public MetadataResult(List<BrokerInfo> brokers, List<TopicMetadata> topics, String error) {
            this.brokers = brokers;
            this.topics = topics;
            this.error = error;
        }

        public List<BrokerInfo> getBrokers() {
            return brokers;
        }

        public List<TopicMetadata> getTopics() {
            return topics;
        }

        public String getError() {
            return error;
        }

        public boolean hasError() {
            return error != null;
        }
    }

    /**
     * Metadata for a topic.
     */
    public static class TopicMetadata {
        private final String topicName;
        private final List<PartitionMetadata> partitions;

        public TopicMetadata(String topicName, List<PartitionMetadata> partitions) {
            this.topicName = topicName;
            this.partitions = partitions;
        }

        public String getTopicName() {
            return topicName;
        }

        public List<PartitionMetadata> getPartitions() {
            return partitions;
        }
    }

    /**
     * Metadata for a partition.
     */
    public static class PartitionMetadata {
        private final int partitionId;
        private final int leaderId;
        private final List<Integer> replicaIds;

        public PartitionMetadata(int partitionId, int leaderId, List<Integer> replicaIds) {
            this.partitionId = partitionId;
            this.leaderId = leaderId;
            this.replicaIds = replicaIds;
        }

        public int getPartitionId() {
            return partitionId;
        }

        public int getLeaderId() {
            return leaderId;
        }

        public List<Integer> getReplicaIds() {
            return replicaIds;
        }
    }
}