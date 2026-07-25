package chat;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;

public class ChatClient {

    // רשימת הפורטים הידועה של אשכול השרתים (כמו בספק - כולם על localhost,
    // פורטים שונים). הלקוח לא צריך להתחבר ל-ZooKeeper ולא צריך לדעת מי
    // ה-Leader: כל שרת (Leader או Follower) יודע להעביר הודעה ל-Leader
    // בעצמו (FORWARD_MSG). כל מה שהלקוח צריך: אם החיבור הנוכחי נופל,
    // לנסות להתחבר לשרת אחר מהרשימה.
    private static final int[] KNOWN_PORTS = {6000, 6001, 6002, 6003};

    private static volatile Socket socket;
    private static volatile PrintWriter writer;
    private static String username;

    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);

        System.out.print("Enter server port: ");
        int initialPort = scanner.nextInt();
        scanner.nextLine();

        System.out.print("Enter your username: ");
        username = scanner.nextLine();

        if (!connect(initialPort) && !connectToAnyKnownServer(initialPort)) {
            System.err.println("Could not connect to any known server.");
            return;
        }

        while (scanner.hasNextLine()) {
            String input = scanner.nextLine();
            sendWithRetry(input);
            if (input.equalsIgnoreCase("exit")) {
                break;
            }
        }
    }

    // מתחבר לפורט נתון, שולח JOIN, ומתחיל להאזין להודעות מהשרת.
    private static boolean connect(int port) {
        try {
            Socket newSocket = new Socket("localhost", port);
            PrintWriter newWriter = new PrintWriter(newSocket.getOutputStream(), true);
            BufferedReader newReader = new BufferedReader(new InputStreamReader(newSocket.getInputStream()));

            newWriter.println("JOIN:" + username);

            socket = newSocket;
            writer = newWriter;

            startListenerThread(newReader);

            System.out.println("Connected to server on port " + port);
            return true;

        } catch (IOException e) {
            return false;
        }
    }

    // מנסה את שאר השרתים הידועים, אחד אחרי השני, עד שמישהו עונה.
    private static boolean connectToAnyKnownServer(int excludePort) {
        for (int port : KNOWN_PORTS) {
            if (port == excludePort) {
                continue;
            }
            System.out.println("Trying to reach server on port " + port + " ...");
            if (connect(port)) {
                return true;
            }
        }
        return false;
    }

    private static void startListenerThread(BufferedReader reader) {
        Thread listener = new Thread(() -> {
            try {
                String serverMessage;
                while ((serverMessage = reader.readLine()) != null) {
                    System.out.println(serverMessage);
                }
            } catch (IOException ignored) {
                // החיבור נפל - נטפל בזה למטה
            }

            System.out.println("Disconnected from server. Reconnecting...");
            reconnect();
        });
        listener.setDaemon(true);
        listener.start();
    }

    private static synchronized void reconnect() {
        int deadPort = socket != null ? socket.getPort() : -1;
        if (connectToAnyKnownServer(deadPort)) {
            System.out.println("Reconnected as " + username + ".");
        } else {
            System.out.println("No server available right now.");
        }
    }

    // שולח הודעה; אם הכתיבה נכשלת (השרת שאליו התחברנו נפל), מתחבר לשרת
    // אחר ידוע ומנסה לשלוח שוב פעם אחת.
    private static synchronized void sendWithRetry(String message) {
        try {
            writer.println(message);
            if (writer.checkError()) {
                throw new IOException("write failed");
            }
        } catch (Exception e) {
            System.out.println("Send failed - server may be down. Reconnecting...");
            int deadPort = socket != null ? socket.getPort() : -1;
            if (connectToAnyKnownServer(deadPort)) {
                writer.println(message);
            } else {
                System.out.println("Message not delivered - no server available.");
            }
        }
    }
}