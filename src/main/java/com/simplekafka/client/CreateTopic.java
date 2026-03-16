package com.simplekafka.client;

import com.simplekafka.broker.Protocol;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;

public class CreateTopic {
    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.out.println("Usage: CreateTopic <host> <port> <topic> <numPartitions>");
            return;
        }

        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String topic = args[2];
        int numPartitions = Integer.parseInt(args[3]);

        try (SocketChannel channel = SocketChannel.open()) {
            channel.connect(new InetSocketAddress(host, port));
            channel.configureBlocking(true);

            ByteBuffer request = Protocol.encodeCreateTopicRequest(topic, numPartitions, (short) 1);
            channel.write(request);

            ByteBuffer response = ByteBuffer.allocate(1024);
            channel.read(response);
            response.flip();

            byte responseType = response.get();
            byte success = response.get();

            if (success == 1) {
                System.out.println("Topic created successfully: " + topic);
            } else {
                System.out.println("Topic creation failed");
            }
        }
    }
}