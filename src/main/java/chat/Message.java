package chat;

import java.time.LocalDateTime;

public class Message {

    private final int id;
    private final String username;
    private final String text;
    private final LocalDateTime timestamp;

    public Message(String username, String text) {
        this(-1, username, text, LocalDateTime.now());
    }

    public Message(int id, String username, String text, LocalDateTime timestamp) {
        this.id = id;
        this.username = username;
        this.text = text;
        this.timestamp = timestamp;
    }

    public int getId() { return id; }
    public String getUsername() { return username; }
    public String getText() { return text; }
    public LocalDateTime getTimestamp() { return timestamp; }

    public String serialize() {
        return id + "|" + username + "|" + text + "|" + timestamp.toString();
    }

    public static Message deserialize(String line) {
        String[] parts = line.split("\\|", 4);
        int id = Integer.parseInt(parts[0]);
        String username = parts[1];
        String text = parts[2];
        LocalDateTime timestamp = LocalDateTime.parse(parts[3]);
        return new Message(id, username, text, timestamp);
    }

    @Override
    public String toString() {
        return "[" + id + "] " + username + ": " + text;
    }
}