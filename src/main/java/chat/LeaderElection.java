package chat;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

public class LeaderElection implements Watcher {

    private static final String CHAT_NAMESPACE = "/chat";
    private static final String ELECTION_NAMESPACE = "/chat/election";

    // הפכתי ל-public כדי ש-ReplicationManager יצביע לאותו נתיב בדיוק,
    // בלי לנחש בין כמה נתיבים אפשריים.
    public static final String SERVERS_NAMESPACE = "/chat/servers";

    private static final String LEADER_NAMESPACE = "/chat/leader";

    private final ZooKeeper zooKeeper;
    private String currentZnodeName;
    private int myPort;
    private volatile boolean isLeader = false;

    public LeaderElection(ZooKeeper zooKeeper) {
        this.zooKeeper = zooKeeper;
    }

    private void ensureParentPathsExist() throws KeeperException, InterruptedException {
        createPersistentNode(CHAT_NAMESPACE);
        createPersistentNode(ELECTION_NAMESPACE);
        createPersistentNode(SERVERS_NAMESPACE);
    }

    private void createPersistentNode(String path) throws KeeperException, InterruptedException {
        if (zooKeeper.exists(path, false) == null) {
            try {
                zooKeeper.create(
                        path,
                        new byte[0],
                        ZooDefs.Ids.OPEN_ACL_UNSAFE,
                        CreateMode.PERSISTENT
                );
            } catch (KeeperException.NodeExistsException ignored) {}
        }
    }

    public void registerServer(int port) throws KeeperException, InterruptedException {
        this.myPort = port;
        ensureParentPathsExist();

        String path = SERVERS_NAMESPACE + "/server-" + port;

        if (zooKeeper.exists(path, false) == null) {
            zooKeeper.create(
                    path,
                    ("localhost:" + port).getBytes(StandardCharsets.UTF_8),
                    ZooDefs.Ids.OPEN_ACL_UNSAFE,
                    CreateMode.EPHEMERAL
            );
            System.out.println("Registered server in ZooKeeper: localhost:" + port);
        }
    }

    public void volunteerForLeadership() throws KeeperException, InterruptedException {
        ensureParentPathsExist();

        String znodePrefix = ELECTION_NAMESPACE + "/c_";

        String znodeFullPath = zooKeeper.create(
                znodePrefix,
                new byte[0],
                ZooDefs.Ids.OPEN_ACL_UNSAFE,
                CreateMode.EPHEMERAL_SEQUENTIAL
        );

        currentZnodeName = znodeFullPath.replace(ELECTION_NAMESPACE + "/", "");
        System.out.println("Created volunteer znode: " + currentZnodeName);
    }

    public void electLeader() throws KeeperException, InterruptedException {
        Stat predecessorStat = null;
        String predecessorZnode = "";

        while (predecessorStat == null) {
            List<String> children = zooKeeper.getChildren(ELECTION_NAMESPACE, false);
            Collections.sort(children);

            if (children.isEmpty()) return;

            String smallestChild = children.get(0);

            if (smallestChild.equals(currentZnodeName)) {
                isLeader = true;
                System.out.println("================================");
                System.out.println("   ROLE UPDATE: I am the LEADER");
                System.out.println("================================");
                announceLeadership();
                return;
            }

            isLeader = false;
            System.out.println("ROLE UPDATE: I am a FOLLOWER");

            int predecessorIndex = Collections.binarySearch(children, currentZnodeName) - 1;
            predecessorZnode = children.get(predecessorIndex);

            predecessorStat = zooKeeper.exists(
                    ELECTION_NAMESPACE + "/" + predecessorZnode,
                    this
            );
        }

        System.out.println("Watching predecessor node: " + predecessorZnode);
    }

    private void announceLeadership() {
        try {
            byte[] data = ("localhost:" + myPort).getBytes(StandardCharsets.UTF_8);

            if (zooKeeper.exists(LEADER_NAMESPACE, false) == null) {
                zooKeeper.create(
                        LEADER_NAMESPACE,
                        data,
                        ZooDefs.Ids.OPEN_ACL_UNSAFE,
                        CreateMode.EPHEMERAL
                );
            } else {
                zooKeeper.setData(LEADER_NAMESPACE, data, -1);
            }

            System.out.println("Announced leadership at localhost:" + myPort);

        } catch (Exception e) {
            System.err.println("Error announcing leadership: " + e.getMessage());
        }
    }

    public boolean isLeader() {
        return isLeader;
    }

    public String getLeaderAddress() {
        try {
            byte[] data = zooKeeper.getData(LEADER_NAMESPACE, false, null);
            return new String(data, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }

    @Override
    public void process(WatchedEvent event) {
        if (event.getType() == Event.EventType.NodeDeleted) {
            System.out.println("--------------------------------");
            System.out.println("Predecessor node lost. Running re-election...");
            System.out.println("--------------------------------");

            try {
                electLeader();
            } catch (KeeperException | InterruptedException e) {
                e.printStackTrace();
            }
        }
    }
}