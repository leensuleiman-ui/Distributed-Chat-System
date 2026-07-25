package chat;

import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.logging.Level;
import java.util.logging.Logger;

public class ChatServer implements Watcher {

    private static final String ZOOKEEPER_ADDRESS = "localhost:2181";
    private static final int SESSION_TIMEOUT = 3000;

    private final int port;
    private ZooKeeper zooKeeper;
    private final MessageStore messageStore = new MessageStore();
    private final ClientRegistry clientRegistry = new ClientRegistry();
    private LeaderElection leaderElection;
    private ReplicationManager replicationManager;

    public ChatServer(int port) {
        this.port = port;
    }

    public void start() throws Exception {
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);

        this.replicationManager = new ReplicationManager(zooKeeper, port);
        this.leaderElection = new LeaderElection(zooKeeper);

        leaderElection.registerServer(port);
        leaderElection.volunteerForLeadership();
        leaderElection.electLeader();

        replicationManager.syncHistoryWithCluster(messageStore);

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Chat Server running on port " + port);

            while (true) {
                Socket socket = serverSocket.accept();
                ClientHandler handler = new ClientHandler(
                        socket, messageStore, replicationManager, clientRegistry, leaderElection);
                new Thread(handler).start();
            }
        }
    }

    @Override
    public void process(WatchedEvent event) {
        // Handled in$ LeaderElection for specific node changes
    }

    public static void main(String[] args) {
        // --- ביטול הודעות ה-DEBUG וה-Ping של ZooKeeper (נקי משגיאות) ---
        Logger.getLogger("org.apache.zookeeper").setLevel(Level.OFF);
        Logger.getLogger("org.apache.zookeeper.ClientCnxn").setLevel(Level.OFF);
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off");

        int port = args.length > 0 ? Integer.parseInt(args[0]) : 5001;
        try {
            new ChatServer(port).start();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}