import api.ChatService;
import distributed.ZkRegistry;
import model.Message;
import model.TcpChatClient;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

/** В Docker проверяет настоящий фасад и ZooKeeper; локально поднимает ту же цепочку. */
class ZkContainerTest {
    @TempDir Path directory;

    @Test
    void facadeUsesZooKeeperOwnersAndPreservesChatIsolation() throws Exception {
        String connect = System.getProperty("zk.connect", System.getenv("ZOOKEEPER_CONNECT"));
        String port = System.getProperty("chat.port", System.getenv("CHAT_PORT"));
        if (connect != null && port != null) {
            verify(System.getProperty("chat.host", System.getenv().getOrDefault("CHAT_HOST", "127.0.0.1")),
                    Integer.parseInt(port), connect, System.getProperty("zk.mode", System.getenv().getOrDefault("ASSIGNMENT_MODE", "election")));
        } else {
            try (TestingServer zk = new TestingServer();
                 var cluster = new ZookeeperTest.Cluster(zk.getConnectString(), "election", directory, 1, 1, 1)) {
                verify("127.0.0.1", cluster.port(), zk.getConnectString(), "election");
            }
        }
    }
    private void verify(String host, int port, String connect, String mode) throws Exception {
        String name = "Анна-" + UUID.randomUUID();
        try (ZkRegistry registry = new ZkRegistry(connect, mode);
             ChatService common = new TcpChatClient(host, port, "Общий");
             ChatService study = new TcpChatClient(host, port, "Учёба")) {
            common.connect(name); study.connect(name);
            Message first = common.sendMessage(name, name + ":Общий");
            Message second = study.sendMessage(name, name + ":Учёба");
            assertTrue(common.getHistory(name).contains(first)); assertFalse(common.getHistory(name).contains(second));
            assertTrue(study.getHistory(name).contains(second)); assertFalse(study.getHistory(name).contains(first));
            common.acknowledgeNotification(name, first.id());
            assertFalse(common.readNotifications(name).contains(first));
            assertTrue(study.readNotifications(name).contains(second));
            for (String chat : List.of("Общий", "Учёба")) {
                var owner = registry.resolve(chat);
                assertNotNull(owner);
                assertTrue(registry.workers().stream().anyMatch(worker -> worker.id().equals(owner.id()) && worker.capacity() > 0));
                assertTrue(registry.client().checkExists().forPath(owner.candidate()).getEphemeralOwner() != 0);
                assertEquals(0, registry.client().checkExists().forPath(registry.key(chat)).getEphemeralOwner());
                if (mode.equals("manual")) assertEquals(owner.id(), registry.assigned(chat));
                else assertNull(registry.assigned(chat));
            }
            common.setNotificationsEnabled(name, false); study.setNotificationsEnabled(name, false);
            study.acknowledgeNotification(name, second.id());
            assertEquals(2, common.disconnectAll(name));
            assertFalse(common.getUserState(name).online()); assertFalse(study.getUserState(name).online());
        }
    }
}
