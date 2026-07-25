package chat;

import org.apache.zookeeper.ZooKeeper;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class ReplicationManager {

    private final ZooKeeper zooKeeper;
    private final int myPort;

    // משמש רק על ה-Leader, כדי להקצות מזהה גלובלי הבא בלי מרוץ בין שתי
    // הודעות שמגיעות במקביל (ישירות מלקוח, או FORWARD_MSG מ-Follower).
    private final Object orderLock = new Object();

    public ReplicationManager(ZooKeeper zooKeeper, int myPort) {
        this.zooKeeper = zooKeeper;
        this.myPort = myPort;
    }

    /**
     * משכפל הודעה. אם השרת הנוכחי הוא ה-Leader, מוקצה לה מזהה גלובלי ייחודי
     * (סדרתי, עולה) לפני האחסון וההפצה - זה מה שמבטיח סדר אחיד אצל כולם.
     * אם השרת הנוכחי אינו ה-Leader, ההודעה מועברת ל-Leader כדי שהוא יקצה
     * לה מזהה ויפיץ אותה.
     */
    public void replicateMessage(Message message, LeaderElection leaderElection, MessageStore messageStore) {
        String leaderAddress = leaderElection.getLeaderAddress();

        if (leaderAddress != null && isLeader(leaderAddress)) {

            Message orderedMessage;

            synchronized (orderLock) {
                int nextId = messageStore.getMessageCount() + 1;
                orderedMessage = new Message(
                        nextId,
                        message.getUsername(),
                        message.getText(),
                        message.getTimestamp()
                );
                messageStore.addMessage(orderedMessage);
            }

            System.out.println("Stored message as Leader: " + orderedMessage);
            broadcastToFollowers(orderedMessage);

        } else if (leaderAddress != null) {
            // השרת הנוכחי הוא Follower - העברת ההודעה ל-Leader
            forwardToLeader(message, leaderAddress);
        } else {
            // גיבוי מקומי במידה ואין Leader זמין (מצב חריג בלבד)
            messageStore.addMessage(message);
        }
    }

    private boolean isLeader(String leaderAddress) {
        return leaderAddress.endsWith(":" + myPort);
    }

    private void forwardToLeader(Message message, String leaderAddress) {
        try {
            String[] parts = leaderAddress.split(":");
            String host = parts[0];
            int port = Integer.parseInt(parts[1]);

            try (Socket socket = new Socket(host, port);
                 PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {
                out.println("FORWARD_MSG|" + message.getUsername() + "|" + message.getText());
            }
        } catch (Exception e) {
            System.err.println("Failed to forward message to Leader: " + e.getMessage());
        }
    }

    private void broadcastToFollowers(Message message) {
        List<String> serverNodes = getAllServersFromZooKeeper();
        System.out.println("--> [Leader] Broadcaster found " + serverNodes.size() + " servers in ZooKeeper.");

        for (String node : serverNodes) {
            if (!node.endsWith(":" + myPort)) {
                System.out.println("--> [Leader] Replicating message to follower: " + node);
                try {
                    String[] parts = node.split(":");
                    String host = parts[0];
                    int port = Integer.parseInt(parts[1]);

                    try (Socket socket = new Socket(host, port);
                         PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {
                        out.println("REPLICATE_MSG|" + message.getId() + "|" + message.getUsername() + "|" + message.getText());
                        System.out.println("--> [Leader] Successfully sent to " + node);
                    }
                } catch (Exception e) {
                    System.err.println("--> [Leader] FAILED to replicate to server " + node + ": " + e.getMessage());
                }
            }
        }
    }

    // מצביע ישירות לנתיב האמיתי שבו LeaderElection רושם את השרתים.
    private List<String> getAllServersFromZooKeeper() {
        List<String> serverAddresses = new ArrayList<>();
        try {
            List<String> children = zooKeeper.getChildren(LeaderElection.SERVERS_NAMESPACE, false);

            for (String child : children) {
                byte[] data = zooKeeper.getData(
                        LeaderElection.SERVERS_NAMESPACE + "/" + child, false, null);

                if (data != null && data.length > 0) {
                    serverAddresses.add(new String(data, StandardCharsets.UTF_8));
                }
            }

        } catch (Exception e) {
            System.err.println("--> [Leader] Failed to fetch servers from ZooKeeper: " + e.getMessage());
        }
        return serverAddresses;
    }

    /**
     * מתבצע פעם אחת, מיד אחרי שהשרת עולה. מוצא שרת אחר שכבר רשום ב-ZooKeeper
     * (אם יש), שולח לו "HISTORY_REQUEST", ומכניס את כל ההודעות שהוא מחזיר
     * ל-messageStore המקומי - כדי ששרת שמצטרף מאוחר לא יתחיל ריק.
     */
    public void syncHistoryWithCluster(MessageStore messageStore) {
        List<String> serverNodes = getAllServersFromZooKeeper();

        for (String node : serverNodes) {

            if (node.endsWith(":" + myPort)) {
                continue; // זה אני
            }

            System.out.println("Syncing history from " + node + " ...");

            try {
                String[] parts = node.split(":");
                String host = parts[0];
                int port = Integer.parseInt(parts[1]);

                try (Socket socket = new Socket(host, port);
                     PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
                     BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {

                    out.println("HISTORY_REQUEST");

                    String line;
                    int count = 0;

                    while ((line = in.readLine()) != null) {
                        if (line.equals("HISTORY_END")) {
                            break;
                        }
                        if (line.startsWith("HISTORY_MSG|")) {
                            Message message = Message.deserialize(line.substring("HISTORY_MSG|".length()));
                            messageStore.addMessage(message);
                            count++;
                        }
                    }

                    System.out.println("Synced " + count + " messages from " + node);
                    return; // שרת אחד מספיק

                }

            } catch (Exception e) {
                System.err.println("Could not sync history from " + node + ": " + e.getMessage());
            }
        }

        if (serverNodes.isEmpty()) {
            System.out.println("No peer servers found - this is probably the first server up.");
        }
    }
}