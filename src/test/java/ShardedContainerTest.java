import api.ChatService;
import model.Message;
import model.TcpChatClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

/** prepare/verify позволяют перезапустить оба контейнера БД между фазами. */
class ShardedContainerTest {
    @TempDir Path directory;

    @Test
    void stateAndGlobalExitWorkAcrossBothChats() throws Exception {
        String phase = System.getProperty("chat.phase", "roundtrip");
        if (!List.of("roundtrip", "prepare", "verify").contains(phase)) throw new IllegalArgumentException("Неверная фаза");
        String marker = System.getProperty("chat.marker");
        String port = System.getProperty("chat.port", System.getenv("CHAT_PORT"));
        if (!phase.equals("roundtrip") && (marker == null || port == null)) {
            throw new IllegalArgumentException("Для prepare/verify нужны chat.marker и chat.port/CHAT_PORT");
        }
        if (marker == null) marker = UUID.randomUUID().toString();
        if (port == null) {
            try (var cluster = new ShardedChatTest.Cluster(directory)) { prepare("127.0.0.1", cluster.port(), marker); }
            try (var cluster = new ShardedChatTest.Cluster(directory)) { verify("127.0.0.1", cluster.port(), marker); }
        } else {
            String host = System.getProperty("chat.host", System.getenv().getOrDefault("CHAT_HOST", "127.0.0.1"));
            if (!phase.equals("verify")) prepare(host, Integer.parseInt(port), marker);
            if (!phase.equals("prepare")) verify(host, Integer.parseInt(port), marker);
        }
    }

    private void prepare(String host, int port, String marker) throws Exception {
        String anna = "Анна-" + marker, boris = "Борис-" + marker;
        for (String room : List.of("Общий", "Учёба")) {
            try (ChatService chat = new TcpChatClient(host, port, room)) {
                chat.connect(anna); chat.connect(boris); chat.disconnect(boris);
                Message message = chat.sendMessage(anna, marker + ":" + room);
                chat.acknowledgeNotification(anna, message.id());
                assertTrue(chat.getHistory(anna).contains(message));
                assertFalse(chat.readNotifications(anna).contains(message));
            }
        }
    }

    private void verify(String host, int port, String marker) throws Exception {
        String anna = "Анна-" + marker, boris = "Борис-" + marker;
        for (String room : List.of("Общий", "Учёба")) {
            try (ChatService chat = new TcpChatClient(host, port, room)) {
                assertTrue(chat.getUserState(anna).online());
                assertNotNull(chat.getUserState(anna).lastConnected());
                assertFalse(chat.getUserState(boris).online());
                chat.connect(boris);
                List<Message> messages = chat.getHistory(boris).stream()
                        .filter(message -> message.text().equals(marker + ":" + room)).toList();
                assertEquals(1, messages.size()); Message message = messages.get(0);
                assertEquals(anna, message.sender());
                assertFalse(chat.readNotifications(anna).contains(message));
                assertTrue(chat.readNotifications(boris).contains(message));
                chat.acknowledgeNotification(boris, message.id());
                chat.acknowledgeNotification(boris, message.id());
                assertFalse(chat.readNotifications(boris).contains(message));
                chat.setNotificationsEnabled(anna, false); chat.setNotificationsEnabled(boris, false);
            }
        }
        try (ChatService chat = new TcpChatClient(host, port)) {
            assertEquals(2, chat.disconnectAll(anna)); assertEquals(0, chat.disconnectAll(anna));
            assertEquals(2, chat.disconnectAll(boris));
        }
        for (String room : List.of("Общий", "Учёба")) {
            try (ChatService chat = new TcpChatClient(host, port, room)) {
                assertFalse(chat.getUserState(anna).online()); assertFalse(chat.getUserState(boris).online());
            }
        }
    }
}
