package com.simplekafka.broker;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Level;
import java.util.logging.Logger;

public class ZookeeperClient implements Watcher {

    private static final Logger LOGGER = Logger.getLogger(ZookeeperClient.class.getName());
    private static final int SESSION_TIMEOUT = 3000;

    private ZooKeeper zooKeeper;
    private CountDownLatch connectedSignal = new CountDownLatch(1);

    private final String host;
    private final int port;

    public ZookeeperClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    private String getConnectString() {
        return host + ":" + port;
    }

    /**
     * Connect to ZooKeeper
     */
    public void connect() throws IOException, InterruptedException {

        zooKeeper = new ZooKeeper(getConnectString(), SESSION_TIMEOUT, this);

        connectedSignal.await();

        createPath("/brokers");
        createPath("/brokers/ids");
        createPath("/topics");
        createPath("/controller");
    }

    /**
     * Create path if it doesn't exist
     */
    private void createPath(String path) {
        try {
            Stat stat = zooKeeper.exists(path, false);
            if (stat == null) {
                zooKeeper.create(
                        path,
                        new byte[0],
                        ZooDefs.Ids.OPEN_ACL_UNSAFE,
                        CreateMode.PERSISTENT
                );
                LOGGER.info("Created path: " + path);
            }
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Error creating path " + path, e);
        }
    }

    /**
     * Create persistent node
     */
    public void createPersistentNode(String path, String data)
            throws KeeperException, InterruptedException {

        Stat stat = zooKeeper.exists(path, false);

        if (stat == null) {

            zooKeeper.create(
                    path,
                    data.getBytes(),
                    ZooDefs.Ids.OPEN_ACL_UNSAFE,
                    CreateMode.PERSISTENT
            );

            LOGGER.info("Created persistent node: " + path);

        } else {

            zooKeeper.setData(path, data.getBytes(), -1);

            LOGGER.info("Updated persistent node: " + path);
        }
    }

    /**
     * Create ephemeral node
     */
    public boolean createEphemeralNode(String path, String data)
            throws KeeperException, InterruptedException {

        Stat stat = zooKeeper.exists(path, false);

        if (stat == null) {

            zooKeeper.create(
                    path,
                    data.getBytes(),
                    ZooDefs.Ids.OPEN_ACL_UNSAFE,
                    CreateMode.EPHEMERAL
            );

            LOGGER.info("Created ephemeral node: " + path);

            return true;

        } else {

            LOGGER.info("Node already exists: " + path);

            return false;
        }
    }

    /**
     * Watch children nodes
     */
    public void watchChildren(String path, ChildrenCallback callback) {

        try {

            List<String> children = zooKeeper.getChildren(path, event -> {

                if (event.getType() == Watcher.Event.EventType.NodeChildrenChanged) {

                    watchChildren(path, callback);
                }
            });

            callback.onChildrenChanged(children);

        } catch (Exception e) {

            LOGGER.log(Level.SEVERE, "Failed to watch children", e);
        }
    }

    /**
     * Watch a specific node
     */
    public void watchNode(String path, NodeCallback callback) {

        try {

            zooKeeper.exists(path, event -> {

                callback.onNodeChanged();

            });

        } catch (Exception e) {

            LOGGER.log(Level.SEVERE, "Failed to watch node", e);
        }
    }

    /**
     * Handle ZooKeeper events
     */
    @Override
    public void process(WatchedEvent event) {

        if (event.getState() == Event.KeeperState.SyncConnected) {

            connectedSignal.countDown();

            LOGGER.info("Connected to ZooKeeper");

        } else if (event.getState() == Event.KeeperState.Disconnected) {

            LOGGER.warning("Disconnected from ZooKeeper");

        } else if (event.getState() == Event.KeeperState.Expired) {

            LOGGER.warning("ZooKeeper session expired");
        }
    }

    public interface ChildrenCallback {
        void onChildrenChanged(List<String> children);
    }

    public interface NodeCallback {
        void onNodeChanged();
    }

}