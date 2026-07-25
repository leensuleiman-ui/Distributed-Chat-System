package chat;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class ClientHandler implements Runnable {

    private final Socket socket;
    private final MessageStore messageStore;
    private final ReplicationManager replicationManager;
    private final ClientRegistry clientRegistry;
    private final LeaderElection leaderElection;

    public ClientHandler(Socket socket, MessageStore messageStore, ReplicationManager replicationManager,
                         ClientRegistry clientRegistry, LeaderElection leaderElection) {
        this.socket = socket;
        this.messageStore = messageStore;
        this.replicationManager = replicationManager;
        this.clientRegistry = clientRegistry;
        this.leaderElection = leaderElection;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            String inputLine = in.readLine();
            if (inputLine == null) return;

            // 0. שרת אחר שרק עלה מבקש היסטוריה מלאה
            if (inputLine.equals("HISTORY_REQUEST")) {
                for (Message message : messageStore.getAllMessages()) {
                    out.println("HISTORY_MSG|" + message.serialize());
                }
                out.println("HISTORY_END");
                return;
            }

            // 1. טיפול בהודעה שהועברה מ-Follower ל-Leader
            if (inputLine.startsWith("FORWARD_MSG|")) {
                String[] parts = inputLine.split("\\|", 3);
                if (parts.length == 3) {
                    Message msg = new Message(parts[1], parts[2]);
                    replicationManager.replicateMessage(msg, leaderElection, messageStore);
                    clientRegistry.broadcast(parts[1] + ": " + parts[2]);
                }
                return;
            }

            // 2. טיפול בקבלת הודעה משוכפלת מה-Leader
            // חשוב: משתמשים במזהה שה-Leader כבר הקצה (parts[1]), לא יוצרים
            // הודעה חדשה עם -1 - אחרת המזהה הגלובלי הולך לאיבוד אצל ה-Followers.
            if (inputLine.startsWith("REPLICATE_MSG|")) {
                String[] parts = inputLine.split("\\|", 4);
                if (parts.length == 4) {
                    int id = Integer.parseInt(parts[1]);
                    Message msg = new Message(id, parts[2], parts[3], java.time.LocalDateTime.now());
                    messageStore.addMessage(msg);
                    System.out.println("Stored replicated message: " + msg);
                    clientRegistry.broadcast(parts[2] + ": " + parts[3]);
                }
                return;
            }

            // 3. התחברות לקוח רגיל
            String username = inputLine.startsWith("JOIN:")
                    ? inputLine.substring(5).trim()
                    : inputLine;

            clientRegistry.add(username, out);
            System.out.println(username + " joined.");
            clientRegistry.broadcast("* " + username + " joined the chat *");

            String clientMessage;
            while ((clientMessage = in.readLine()) != null) {
                Message msg = new Message(username, clientMessage);
                replicationManager.replicateMessage(msg, leaderElection, messageStore);

                if (leaderElection.isLeader()) {
                    clientRegistry.broadcast(username + ": " + clientMessage);
                }
            }

        } catch (Exception e) {
            // טיפול בניתוק לקוח
        }
    }
}