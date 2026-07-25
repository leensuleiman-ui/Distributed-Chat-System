package chat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class MessageStore {

    private final List<Message> messages = Collections.synchronizedList(new ArrayList<>());

    public void addMessage(Message message) {
        synchronized (messages) {
            messages.add(message);
        }
    }

    public List<Message> getAllMessages() {
        synchronized (messages) {
            return new ArrayList<>(messages);
        }
    }

    public int getMessageCount() {
        return messages.size();
    }
}