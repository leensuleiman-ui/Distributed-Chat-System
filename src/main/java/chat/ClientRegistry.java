package chat;

import java.io.PrintWriter;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ClientRegistry {

    private final Map<String, PrintWriter> activeClients = new ConcurrentHashMap<>();

    public void add(String username, PrintWriter writer) {
        activeClients.put(username, writer);
    }

    public void remove(String username) {
        activeClients.remove(username);
    }

    public void broadcast(String message) {
        for (PrintWriter writer : activeClients.values()) {
            writer.println(message);
        }
    }
}
