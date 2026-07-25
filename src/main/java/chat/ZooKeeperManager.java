package chat;

import org.apache.zookeeper.ZooKeeper;

import java.io.IOException;

public class ZooKeeperManager {

    private static final String ZOOKEEPER_ADDRESS = "localhost:2181";
    private static final int SESSION_TIMEOUT = 3000;

    private ZooKeeper zooKeeper;

    public void connect() throws IOException {

        zooKeeper = new ZooKeeper(
                ZOOKEEPER_ADDRESS,
                SESSION_TIMEOUT,
                event -> System.out.println("ZooKeeper Event: " + event)
        );

        System.out.println("Connected to ZooKeeper");
    }

    public ZooKeeper getZooKeeper() {
        return zooKeeper;
    }

    public void close() throws InterruptedException {

        if (zooKeeper != null) {
            zooKeeper.close();
        }

        System.out.println("ZooKeeper connection closed");
    }

}