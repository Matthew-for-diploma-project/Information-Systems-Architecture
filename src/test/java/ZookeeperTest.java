import api.ChatService;
import distributed.*;
import model.*;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

class ZookeeperTest {
    @TempDir Path directory;

    @Test
    void processorsElectOneOwnerAndFullProcessorDoesNotVoteForAnotherChat() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1);
             ChatService common = cluster.client("Общий"); ChatService study = cluster.client("Учёба")) {
            assertTrue(cluster.router.registry().chats().isEmpty());
            common.connect("Анна");
            var first = cluster.router.registry().resolve("Общий");
            ZkWorker winner = cluster.worker(first.id());
            var candidate = cluster.router.registry().client().checkExists().forPath(first.candidate());
            assertEquals(winner.registry().client().getZookeeperClient().getZooKeeper().getSessionId(), candidate.getEphemeralOwner());
            assertNotEquals(cluster.router.registry().client().getZookeeperClient().getZooKeeper().getSessionId(), candidate.getEphemeralOwner());
            assertNull(cluster.router.registry().assigned("Общий"));
            assertEquals(0, cluster.router.registry().client().checkExists().forPath(cluster.router.registry().key("Общий")).getEphemeralOwner());
            study.connect("Анна");
            var second = cluster.router.registry().resolve("Учёба");
            assertNotEquals(first.id(), second.id());
            for (String child : cluster.router.registry().client().getChildren().forPath(cluster.router.registry().key("Учёба") + "/candidates")) {
                var stat = cluster.router.registry().client().checkExists().forPath(cluster.router.registry().key("Учёба") + "/candidates/" + child);
                if (stat != null) assertNotEquals(candidate.getEphemeralOwner(), stat.getEphemeralOwner());
            }
            ZkWorker follower = cluster.workers.stream().filter(w -> !w.id().equals(first.id())).findFirst().orElseThrow();
            assertThrows(IllegalStateException.class, () -> Wire.call("127.0.0.1", follower.port(),
                    new Packet("SEND", List.of("Анна", "Чужой обработчик"), "Общий")));
            assertTrue(common.getHistory("Анна").isEmpty());
        }
    }

    @Test
    void zeroCapacityNeverCreatesCandidatesOrAnOwner() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 0);
             ChatService client = cluster.client("Общий")) {
            assertThrows(IllegalStateException.class, () -> client.connect("Анна"));
            ZkRegistry registry = cluster.router.registry();
            assertEquals(List.of("Общий"), registry.chats());
            assertNull(registry.owner("Общий"));
            assertTrue(registry.client().getChildren().forPath(registry.key("Общий") + "/candidates").isEmpty());
            assertTrue(registry.workers().stream().allMatch(w -> w.capacity() == 0 && w.used() == 0));
        }
    }

    @Test
    void twoFacadesManuallyAssignLeastLoadedProcessorsWithoutOverbooking() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "manual", directory, 2, 2, 0);
             ZkRouter other = new ZkRouter(zk.getConnectString(), "manual", List.of("Общий", "Учёба"))) {
            ExecutorService pool = Executors.newFixedThreadPool(2);
            CountDownLatch ready = new CountDownLatch(2), start = new CountDownLatch(1);
            try {
                List<Future<?>> tasks = new ArrayList<>();
                List<ZkRouter> routers = List.of(cluster.router, other);
                List<String> chats = List.of("Общий", "Учёба");
                for (int i = 0; i < 2; i++) {
                    int index = i;
                    tasks.add(pool.submit(() -> {
                        ready.countDown();
                        if (!start.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Нет старта");
                        return routers.get(index).apply(new Packet("CONNECT", List.of("Анна"), chats.get(index)));
                    }));
                }
                assertTrue(ready.await(5, TimeUnit.SECONDS)); start.countDown();
                for (Future<?> task : tasks) task.get(12, TimeUnit.SECONDS);
            } finally { start.countDown(); pool.shutdownNow(); assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS)); }
            ZkRegistry registry = cluster.router.registry();
            var first = registry.resolve("Общий"); var second = registry.resolve("Учёба");
            assertNotEquals(first.id(), second.id());
            for (String chat : List.of("Общий", "Учёба")) {
                assertEquals(registry.owner(chat).id(), registry.assigned(chat));
                assertEquals(0, registry.client().checkExists().forPath(registry.key(chat) + "/assignment").getEphemeralOwner());
            }
            String unavailable = cluster.workers.get(2).id();
            assertNotEquals(unavailable, first.id()); assertNotEquals(unavailable, second.id());
        }
    }

    @Test
    void concurrentMessagesThroughElectedOwnerSurviveItsReplacement() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1)) {
            ExecutorService pool = Executors.newFixedThreadPool(3);
            CountDownLatch ready = new CountDownLatch(3), start = new CountDownLatch(1);
            List<String> names = List.of("Анна", "Вера", "Борис");
            try {
                List<Future<?>> tasks = new ArrayList<>();
                for (String name : names) tasks.add(pool.submit(() -> {
                    try (ChatService chat = cluster.client("Общий")) {
                        chat.connect(name); ready.countDown();
                        if (!start.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("Нет старта");
                        for (int i = 0; i < 10; i++) chat.sendMessage(name, name + "-" + i);
                    }
                    return null;
                }));
                assertTrue(ready.await(10, TimeUnit.SECONDS)); start.countDown();
                for (Future<?> task : tasks) task.get(20, TimeUnit.SECONDS);
            } finally { start.countDown(); pool.shutdownNow(); assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS)); }
            try (ChatService chat = cluster.client("Общий")) {
                assertEquals(33, chat.getMetrics().getRequestsCount());
                assertEquals(90, chat.getMetrics().getNotificationsCount());
                List<Message> history = chat.getHistory("Анна"); assertEquals(30, history.size());
                Set<String> expected = new HashSet<>();
                for (String name : names) for (int i = 0; i < 10; i++) expected.add(name + "-" + i);
                assertEquals(expected, new HashSet<>(history.stream().map(Message::text).toList()));
                for (int i = 0; i < history.size(); i++) assertEquals(i + 1L, history.get(i).id());
                var previous = cluster.router.registry().resolve("Общий"); cluster.worker(previous.id()).close();
                for (String name : names) assertEquals(history, chat.readNotifications(name));
                assertEquals(history, chat.getHistory("Анна"));
            }
        }
    }

    @Test
    void leaderFailurePreservesDataAndOldTokenCannotWrite() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1);
             ChatService chat = cluster.client("Общий")) {
            chat.connect("Анна"); chat.connect("Борис"); chat.disconnect("Борис");
            Message message = chat.sendMessage("Анна", "До смены обработчика");
            chat.acknowledgeNotification("Анна", message.id());
            var old = cluster.router.registry().resolve("Общий");
            cluster.worker(old.id()).close();
            assertEquals(List.of(message), chat.getHistory("Анна"));
            var next = cluster.router.registry().resolve("Общий");
            assertNotEquals(old.id(), next.id()); assertTrue(next.epoch() > old.epoch());
            var store = cluster.stores.get("Общий");
            try (ChatService stale = new ChatServer(new BusinessMain.RemoteRepository(store.host(), store.port(), old.epoch()))) {
                assertThrows(IllegalStateException.class, () -> stale.connect("Нарушитель"));
            }
            assertEquals(2, chat.getUsers().size());
            chat.connect("Борис");
            assertEquals(List.of(message), chat.readNotifications("Борис"));
            assertTrue(chat.readNotifications("Анна").isEmpty());
        }
    }

    @Test
    void losingZooKeeperStopsProcessingAndReconnectRestoresIt() throws Exception {
        try (TestingServer zk = new TestingServer(); Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1);
             ChatService chat = cluster.client("Общий")) {
            chat.connect("Анна"); Message message = chat.sendMessage("Анна", "Перед остановкой ZooKeeper");
            zk.stop();
            await(() -> cluster.workers.stream().noneMatch(w -> w.registry().connected()));
            assertThrows(IllegalStateException.class, () -> chat.sendMessage("Анна", "Не должно сохраниться"));
            zk.restart();
            await(() -> {
                try { return cluster.router.registry().owner("Общий") != null; }
                catch (IllegalStateException error) { return false; }
            });
            assertEquals(List.of(message), chat.getHistory("Анна"));
        }
    }

    @Test
    void fullServiceRestartPreservesKeysBothShardsAndAcknowledgements() throws Exception {
        try (TestingServer zk = new TestingServer()) {
            List<Message> messages = new ArrayList<>();
            try (Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1)) {
                for (String room : List.of("Общий", "Учёба")) {
                    try (ChatService chat = cluster.client(room)) {
                        chat.connect("Анна"); chat.connect("Борис"); chat.disconnect("Борис");
                        Message message = chat.sendMessage("Анна", room); messages.add(message);
                        chat.acknowledgeNotification("Анна", message.id());
                    }
                }
            }
            try (Cluster cluster = new Cluster(zk.getConnectString(), "election", directory, 1, 1, 1)) {
                assertEquals(List.of("Общий", "Учёба"), cluster.router.registry().chats());
                int index = 0;
                for (String room : List.of("Общий", "Учёба")) {
                    try (ChatService chat = cluster.client(room)) {
                        assertTrue(chat.getUserState("Анна").online());
                        assertFalse(chat.getUserState("Борис").online()); chat.connect("Борис");
                        assertEquals(List.of(messages.get(index)), chat.getHistory("Борис"));
                        assertEquals(List.of(messages.get(index)), chat.readNotifications("Борис"));
                        assertTrue(chat.readNotifications("Анна").isEmpty()); index++;
                    }
                }
                try (ChatService chat = cluster.client("Общий")) {
                    assertEquals(2, chat.disconnectAll("Анна")); assertEquals(0, chat.disconnectAll("Анна"));
                }
            }
        }
    }

    static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(20);
        assertTrue(condition.getAsBoolean(), "Не дождались состояния ZooKeeper");
    }

    static final class Cluster implements AutoCloseable {
        private final List<org.h2.tools.Server> databases = new ArrayList<>();
        private final List<Wire.Server> storageServers = new ArrayList<>();
        final Map<String, ZkRegistry.Address> stores = new LinkedHashMap<>();
        final List<ZkWorker> workers = new ArrayList<>();
        ZkRouter router;
        private TcpChatServer facade;
        Cluster(String connect, String mode, Path directory, int... capacities) throws Exception {
            try {
                for (String room : List.of("Общий", "Учёба")) {
                    Path path = directory.resolve(room.equals("Общий") ? "common/chat" : "study/chat");
                    var database = DatabaseMain.start(path, 0); databases.add(database);
                    String url = "jdbc:h2:tcp://127.0.0.1:" + database.getPort() + "/chat;WRITE_DELAY=0";
                    var storage = StorageMain.start(url, "127.0.0.1", 0); storageServers.add(storage);
                    stores.put(room, new ZkRegistry.Address("127.0.0.1", storage.port()));
                }
                for (int capacity : capacities) workers.add(new ZkWorker(connect, mode, stores, capacity, "127.0.0.1", 0, "127.0.0.1"));
                router = new ZkRouter(connect, mode, List.of("Общий", "Учёба"));
                facade = FacadeMain.start(router, "127.0.0.1", 0);
            } catch (Exception error) { close(); throw error; }
        }
        int port() { return facade.getPort(); }
        ChatService client(String room) throws Exception { return new TcpChatClient("127.0.0.1", port(), room); }
        ZkWorker worker(String id) { return workers.stream().filter(w -> w.id().equals(id)).findFirst().orElseThrow(); }
        @Override public void close() {
            try { if (facade != null) facade.close(); else if (router != null) router.close(); }
            finally {
                try { for (ZkWorker worker : workers) worker.close(); }
                finally {
                    try { for (Wire.Server storage : storageServers) storage.close(); }
                    finally { for (var database : databases) database.stop(); }
                }
            }
        }
    }
}
