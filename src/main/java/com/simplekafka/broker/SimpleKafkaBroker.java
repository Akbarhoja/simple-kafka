package com.simplekafka.broker;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

public class SimpleKafkaBroker {

    private static final Logger LOGGER = Logger.getLogger(SimpleKafkaBroker.class.getName());
    private static final String DATA_DIR = "data";

    private final int brokerId;
    private final String brokerHost;
    private final int brokerPort;

    private final Map<String, Map<Integer, Partition>> topics;

    private final ExecutorService executor;

    private final ServerSocketChannel serverChannel;

    private final AtomicBoolean isRunning;

    private final ZookeeperClient zkClient;

    public SimpleKafkaBroker(int brokerId, String host, int port, int zkPort) throws IOException {

        this.brokerId = brokerId;
        this.brokerHost = host;
        this.brokerPort = port;

        this.topics = new ConcurrentHashMap<>();

        this.executor = Executors.newFixedThreadPool(10);

        this.serverChannel = ServerSocketChannel.open();

        this.isRunning = new AtomicBoolean(false);

        File dataDir = new File(DATA_DIR + File.separator + brokerId);
        if (!dataDir.exists()) {
            dataDir.mkdirs();
        }

        this.zkClient = new ZookeeperClient("localhost", zkPort);
    }

    public void start() throws Exception {

        serverChannel.bind(new InetSocketAddress(brokerHost, brokerPort));

        serverChannel.configureBlocking(false);

        zkClient.connect();

        registerWithZookeeper();

        isRunning.set(true);

        LOGGER.info("Broker started on port " + brokerPort);

        acceptConnections();
    }

    public void stop() {

        isRunning.set(false);

        try {
            serverChannel.close();
        } catch (IOException e) {
            e.printStackTrace();
        }

        executor.shutdown();

        LOGGER.info("Broker stopped");
    }

    private void registerWithZookeeper() {

        try {

            String path = "/brokers/ids/" + brokerId;

            String data = brokerHost + ":" + brokerPort;

            zkClient.createEphemeralNode(path, data);

        } catch (Exception e) {

            LOGGER.severe("Failed to register broker in ZooKeeper");
        }
    }

    private void acceptConnections() {

        new Thread(() -> {

            while (isRunning.get()) {

                try {

                    SocketChannel clientChannel = serverChannel.accept();

                    if (clientChannel != null) {

                        clientChannel.configureBlocking(false);

                        executor.submit(() -> handleClient(clientChannel));
                    }

                    Thread.sleep(100);

                } catch (Exception e) {

                    LOGGER.severe("Connection error");
                }
            }

        }).start();
    }

    private void handleClient(SocketChannel clientChannel) {

        try {

            ByteBuffer buffer = ByteBuffer.allocate(1024);

            while (clientChannel.isOpen() && isRunning.get()) {

                buffer.clear();

                int bytesRead = clientChannel.read(buffer);

                if (bytesRead > 0) {

                    buffer.flip();

                    processClientMessage(clientChannel, buffer);
                }

                else if (bytesRead < 0) {

                    clientChannel.close();
                    break;
                }

                Thread.sleep(50);
            }

        } catch (Exception e) {

            LOGGER.warning("Client error");

        } finally {

            try {
                clientChannel.close();
            } catch (IOException ignored) {}
        }
    }

    private void processClientMessage(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {

        byte messageType = buffer.get();

        switch (messageType) {

            case Protocol.PRODUCE:
                handleProduceRequest(clientChannel, buffer);
                break;

            case Protocol.FETCH:
                handleFetchRequest(clientChannel, buffer);
                break;

            case Protocol.METADATA:
                handleMetadataRequest(clientChannel);
                break;

            case Protocol.CREATE_TOPIC:
                handleCreateTopicRequest(clientChannel, buffer);
                break;

            default:
                Protocol.sendErrorResponse(clientChannel, "Unknown message type");
        }
    }

    private void handleProduceRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {

        short topicLen = buffer.getShort();
        byte[] topicBytes = new byte[topicLen];
        buffer.get(topicBytes);

        String topic = new String(topicBytes);

        int partitionId = buffer.getInt();

        int msgLen = buffer.getInt();
        byte[] message = new byte[msgLen];
        buffer.get(message);

        Map<Integer, Partition> partitions = topics.get(topic);

        if (partitions == null) {
            Protocol.sendErrorResponse(clientChannel, "Topic not found");
            return;
        }

        Partition partition = partitions.get(partitionId);

        long offset = partition.append(message);

        ByteBuffer response = ByteBuffer.allocate(1 + 8 + 1);

        response.put(Protocol.PRODUCE_RESPONSE);
        response.putLong(offset);
        response.put((byte) 1);

        response.flip();

        clientChannel.write(response);
    }

    private void handleFetchRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {

        short topicLen = buffer.getShort();
        byte[] topicBytes = new byte[topicLen];
        buffer.get(topicBytes);

        String topic = new String(topicBytes);

        int partitionId = buffer.getInt();

        long offset = buffer.getLong();

        int maxBytes = buffer.getInt();

        Map<Integer, Partition> partitions = topics.get(topic);

        if (partitions == null) {

            Protocol.sendErrorResponse(clientChannel, "Topic not found");
            return;
        }

        Partition partition = partitions.get(partitionId);

        List<byte[]> messages = partition.readMessages(offset, maxBytes);

        int totalSize = 1 + 1 + 4;

        for (byte[] msg : messages) {
            totalSize += 8 + 4 + msg.length;
        }

        ByteBuffer response = ByteBuffer.allocate(totalSize);

        response.put(Protocol.FETCH_RESPONSE);
        response.put((byte) 1);
        response.putInt(messages.size());

        long currentOffset = offset;

        for (byte[] msg : messages) {

            response.putLong(currentOffset++);
            response.putInt(msg.length);
            response.put(msg);
        }

        response.flip();

        clientChannel.write(response);
    }

    private void handleMetadataRequest(SocketChannel clientChannel) throws IOException {

        ByteBuffer response = ByteBuffer.allocate(32);

        response.put(Protocol.METADATA_RESPONSE);
        response.put((byte) 1);

        response.putInt(1);

        response.putInt(brokerId);

        byte[] hostBytes = brokerHost.getBytes();

        response.putShort((short) hostBytes.length);
        response.put(hostBytes);

        response.putInt(brokerPort);

        response.putInt(0);

        response.flip();

        clientChannel.write(response);
    }

    private void handleCreateTopicRequest(SocketChannel clientChannel, ByteBuffer buffer) throws IOException {

        short topicLen = buffer.getShort();
        byte[] topicBytes = new byte[topicLen];
        buffer.get(topicBytes);

        String topic = new String(topicBytes);

        int partitions = buffer.getInt();

        createTopic(topic, partitions);

        ByteBuffer response = ByteBuffer.allocate(2);

        response.put(Protocol.CREATE_TOPIC_RESPONSE);
        response.put((byte) 1);

        response.flip();

        clientChannel.write(response);
    }

    private void createTopic(String topic, int numPartitions) {

        Map<Integer, Partition> partitionMap = new HashMap<>();

        for (int i = 0; i < numPartitions; i++) {

            try {

                String dir = DATA_DIR + "/" + brokerId + "/" + topic + "/" + i;

                Partition p = new Partition(i, dir);

                partitionMap.put(i, p);

            } catch (Exception e) {

                LOGGER.warning("Failed creating partition");
            }
        }

        topics.put(topic, partitionMap);

        LOGGER.info("Created topic " + topic);
    }

    public static void main(String[] args) throws Exception {

        int brokerId = Integer.parseInt(args[0]);
        String host = args[1];
        int port = Integer.parseInt(args[2]);
        int zkPort = Integer.parseInt(args[3]);

        SimpleKafkaBroker broker = new SimpleKafkaBroker(brokerId, host, port, zkPort);

        broker.start();
    }
}