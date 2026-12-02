import api.ChatService;
import distributed.*;
import model.Message;
import model.TcpChatClient;
import model.TcpChatServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class ShardedChatTest {
    @TempDir Path directory;

    @Test
    void chatsHaveIndependentUsersHistoryAndAcknowledgements() throws Exception {
        try (Cluster cluster = new Cluster(directory);
             ChatService common = cluster.client("Общий"); ChatService study = cluster.client("Учёба")) {
            common.connect("Анна"); study.connect("Анна"); study.connect("Вера");
            Message first = common.sendMessage("Анна", "Общий чат\n\t\\\0");
            Message second = study.sendMessage("Анна", "Учебный чат");
            // Локальные ID могут совпадать: базы действительно независимы.
            assertEquals(1, first.id()); assertEquals(first.id(), second.id());
            assertEquals(List.of(first), common.getHistory("Анна"));
            assertEquals(List.of(second), study.getHistory("Анна"));
            assertEquals(1, common.getUsers().size()); assertEquals(2, study.getUsers().size());
            assertThrows(IllegalArgumentException.class, () -> common.getUserState("Вера"));
            assertEquals(3, common.getMetrics().getNotificationsCount());
            common.acknowledgeNotification("Анна", first.id());
            assertTrue(common.readNotifications("Анна").isEmpty());
            assertEquals(List.of(second), study.readNotifications("Анна"));
            assertEquals(List.of(second), study.readNotifications("Вера"));
            try (ChatService legacy = new TcpChatClient("127.0.0.1", cluster.port())) {
                assertEquals(List.of(first), legacy.getHistory("Анна"));
            }
        }
    }

    @Test
    void disconnectAllChangesOnlyTheSpecifiedUserAndPreservesQueues() throws Exception {
        try (Cluster cluster = new Cluster(directory);
             ChatService common = cluster.client("Общий"); ChatService study = cluster.client("Учёба")) {
            common.connect("Анна"); study.connect("Анна"); study.connect("Борис");
            Message first = common.sendMessage("Анна", "Первый чат");
            Message second = study.sendMessage("Анна", "Второй чат");
            study.setNotificationsEnabled("Анна", false);
            var before = study.getUserState("Анна");
            assertEquals(2, common.disconnectAll("Анна"));
            assertFalse(common.getUserState("Анна").online());
            var after = study.getUserState("Анна");
            assertFalse(after.online());
            assertEquals(before.lastConnected(), after.lastConnected());
            assertFalse(after.notificationsEnabled());
            assertTrue(study.getUserState("Борис").online());
            assertThrows(IllegalStateException.class, () -> common.sendMessage("Анна", "Нельзя"));
            assertThrows(IllegalStateException.class, () -> study.sendMessage("Анна", "Нельзя"));
            assertEquals(0, study.disconnectAll("Анна"));
            assertEquals(0, study.disconnectAll("Не зарегистрирован"));
            common.connect("Анна"); study.connect("Анна");
            assertFalse(study.getUserState("Анна").notificationsEnabled());
            assertEquals(List.of(first), common.readNotifications("Анна"));
            assertEquals(List.of(second), study.readNotifications("Анна"));
        }
    }

    @Test
    void concurrentWritesToDifferentShardsSurviveRestart() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2), start = new CountDownLatch(1);
        try (Cluster cluster = new Cluster(directory)) {
            try {
                List<Future<?>> tasks = new ArrayList<>();
                for (String room : List.of("Общий", "Учёба")) tasks.add(pool.submit(() -> {
                    try (ChatService chat = cluster.client(room)) {
                        chat.connect("Анна"); ready.countDown();
                        if (!start.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("Нет старта");
                        for (int i = 0; i < 10; i++) chat.sendMessage("Анна", room + "-" + i);
                    }
                    return null;
                }));
                assertTrue(ready.await(10, TimeUnit.SECONDS)); start.countDown();
                for (Future<?> task : tasks) task.get(20, TimeUnit.SECONDS);
            } finally {
                start.countDown(); pool.shutdownNow(); assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
        try (Cluster cluster = new Cluster(directory); ChatService client = cluster.client("Общий")) {
            assertEquals(22, client.getMetrics().getRequestsCount());
            assertEquals(20, client.getMetrics().getNotificationsCount());
            for (String room : List.of("Общий", "Учёба")) {
                try (ChatService chat = cluster.client(room)) {
                    List<Message> history = chat.getHistory("Анна");
                    assertEquals(10, history.size());
                    assertEquals(history, chat.readNotifications("Анна"));
                    for (int i = 0; i < 10; i++) {
                        assertEquals(i + 1L, history.get(i).id());
                        assertEquals(room + "-" + i, history.get(i).text());
                    }
                }
            }
        }
    }

    @Test
    void restartPreservesOfflineNotificationsAndAcknowledgementsInBothShards() throws Exception {
        List<Message> messages = new ArrayList<>();
        try (Cluster cluster = new Cluster(directory)) {
            for (String room : List.of("Общий", "Учёба")) {
                try (ChatService chat = cluster.client(room)) {
                    chat.connect("Анна"); chat.connect("Борис"); chat.disconnect("Борис");
                    Message message = chat.sendMessage("Анна", room); messages.add(message);
                    chat.acknowledgeNotification("Анна", message.id());
                }
            }
        }
        try (Cluster cluster = new Cluster(directory)) {
            int index = 0;
            for (String room : List.of("Общий", "Учёба")) {
                try (ChatService chat = cluster.client(room)) {
                    assertTrue(chat.getUserState("Анна").online());
                    assertFalse(chat.getUserState("Борис").online()); chat.connect("Борис");
                    assertTrue(chat.readNotifications("Анна").isEmpty());
                    Message expected = messages.get(index++);
                    assertEquals(List.of(expected), chat.getHistory("Борис"));
                    assertEquals(List.of(expected), chat.readNotifications("Борис"));
                    assertEquals(List.of(expected), chat.readNotifications("Борис"));
                    if (room.equals("Общий")) chat.acknowledgeNotification("Борис", expected.id());
                }
            }
        }
        try (Cluster cluster = new Cluster(directory);
             ChatService common = cluster.client("Общий"); ChatService study = cluster.client("Учёба")) {
            assertTrue(common.readNotifications("Борис").isEmpty());
            assertEquals(List.of(messages.get(1)), study.readNotifications("Борис"));
        }
    }

    @Test
    void unavailableShardNeverRedirectsWritesAndGlobalExitCanBeRetried() throws Exception {
        try (Cluster cluster = new Cluster(directory);
             ChatService common = cluster.client("Общий"); ChatService study = cluster.client("Учёба")) {
            common.connect("Анна"); study.connect("Анна");
            int port = cluster.study.business.port(); cluster.study.business.close();
            Message message = common.sendMessage("Анна", "Другой шард доступен");
            assertThrows(IllegalStateException.class, () -> study.connect("Вера"));
            assertEquals(List.of(message), common.getHistory("Анна"));
            assertEquals(1, common.getUsers().size());
            assertThrows(IllegalStateException.class, common::getMetrics);
            assertThrows(IllegalStateException.class, () -> common.disconnectAll("Анна"));
            assertFalse(common.getUserState("Анна").online());
            cluster.study.business = BusinessMain.start("127.0.0.1", cluster.study.storage.port(), "127.0.0.1", port);
            assertThrows(IllegalArgumentException.class, () -> study.getUserState("Вера"));
            assertTrue(study.getUserState("Анна").online());
            assertEquals(1, study.disconnectAll("Анна"));
            assertFalse(study.getUserState("Анна").online());
            assertEquals(0, common.disconnectAll("Анна"));
        }
    }

    /** Два независимых H2 + storage + business и один общий вход. */
    static final class Cluster implements AutoCloseable {
        private Shard common, study;
        private TcpChatServer facade;
        Cluster(Path directory) throws Exception {
            try {
                common = new Shard(directory.resolve("common/chat"));
                study = new Shard(directory.resolve("study/chat"));
                String configuration = "Общий=127.0.0.1:" + common.business.port()
                        + ",Учёба=127.0.0.1:" + study.business.port();
                facade = FacadeMain.start(ShardRouter.fromConfiguration(configuration), "127.0.0.1", 0);
            } catch (Exception error) { close(); throw error; }
        }
        int port() { return facade.getPort(); }
        ChatService client(String room) throws Exception { return new TcpChatClient("127.0.0.1", port(), room); }
        @Override public void close() {
            try { if (facade != null) facade.close(); }
            finally { try { if (study != null) study.close(); } finally { if (common != null) common.close(); } }
        }
    }
    private static final class Shard implements AutoCloseable {
        private final org.h2.tools.Server database;
        private Wire.Server storage, business;
        Shard(Path path) throws Exception {
            database = DatabaseMain.start(path, 0);
            try {
                String url = "jdbc:h2:tcp://127.0.0.1:" + database.getPort() + "/chat;WRITE_DELAY=0";
                storage = StorageMain.start(url, "127.0.0.1", 0);
                business = BusinessMain.start("127.0.0.1", storage.port(), "127.0.0.1", 0);
            } catch (Exception error) { close(); throw error; }
        }
        @Override public void close() {
            try { if (business != null) business.close(); }
            finally { try { if (storage != null) storage.close(); } finally { database.stop(); } }
        }
    }
}
