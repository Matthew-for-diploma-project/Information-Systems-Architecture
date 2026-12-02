package distributed;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** ZooKeeper хранит только координацию. Сообщения и уведомления остаются в H2. */
public final class ZkRegistry implements AutoCloseable {
    public record Address(String host, int port) {
        public static Address parse(String value) {
            int colon = value.lastIndexOf(':');
            if (colon < 1) throw new IllegalArgumentException("Нужен адрес host:port");
            int port = Integer.parseInt(value.substring(colon + 1));
            if (port < 1 || port > 65535) throw new IllegalArgumentException("Неверный порт");
            return new Address(value.substring(0, colon), port);
        }
    }
    public record Worker(String id, Address address, int capacity, int used) { }
    public record Owner(String id, Address address, long epoch, String candidate) { }
    private final CuratorFramework client;
    private final String mode, root;
    private final Set<String> offered = java.util.concurrent.ConcurrentHashMap.newKeySet();

    public ZkRegistry(String connect, String mode) {
        if (!Set.of("manual", "election").contains(mode)) throw new IllegalArgumentException("Режим: manual или election");
        this.mode = mode; root = "/group-chat/" + mode;
        client = CuratorFrameworkFactory.builder().connectString(connect).sessionTimeoutMs(6000)
                .connectionTimeoutMs(3000).retryPolicy(new ExponentialBackoffRetry(100, 3)).build();
        client.start();
        try {
            if (!client.blockUntilConnected(5, TimeUnit.SECONDS)) throw new IllegalStateException("ZooKeeper недоступен");
            persistent(root + "/keys", new byte[0]); persistent(root + "/workers", new byte[0]);
        } catch (Exception error) { client.close(); throw failure(error); }
    }
    public CuratorFramework client() { return client; }
    public String root() { return root; }
    public String mode() { return mode; }
    public boolean connected() { return client.getZookeeperClient().isConnected(); }
    public String key(String chat) {
        return root + "/keys/" + Base64.getUrlEncoder().withoutPadding().encodeToString(chat.getBytes(StandardCharsets.UTF_8));
    }
    public void offer(String chat) {
        if (offered.contains(chat)) return;
        run(() -> {
            persistent(key(chat), chat.getBytes(StandardCharsets.UTF_8));
            persistent(key(chat) + "/candidates", new byte[0]);
            persistent(key(chat) + "/leaders", new byte[0]); return null;
        });
        offered.add(chat);
    }
    public List<String> chats() {
        return run(() -> {
            List<String> result = new ArrayList<>();
            for (String child : client.getChildren().forPath(root + "/keys")) {
                result.add(new String(client.getData().forPath(root + "/keys/" + child), StandardCharsets.UTF_8));
            }
            return result.stream().sorted().toList();
        });
    }
    public void register(Worker worker) {
        run(() -> {
            String path = root + "/workers/" + worker.id();
            byte[] data = bytes(Packet.of("WORKER", worker.address().host(), "" + worker.address().port(),
                    "" + worker.capacity(), "" + worker.used()));
            try { client.create().withMode(CreateMode.EPHEMERAL).forPath(path, data); }
            catch (KeeperException.NodeExistsException exists) {
                if (!Arrays.equals(client.getData().forPath(path), data)) client.setData().forPath(path, data);
            }
            return null;
        });
    }
    public List<Worker> workers() {
        return run(() -> {
            List<Worker> result = new ArrayList<>();
            for (String id : client.getChildren().forPath(root + "/workers")) {
                try {
                    List<String> values = packet(client.getData().forPath(root + "/workers/" + id)).values();
                    result.add(new Worker(id, new Address(values.get(0), Integer.parseInt(values.get(1))),
                            Integer.parseInt(values.get(2)), Integer.parseInt(values.get(3))));
                } catch (KeeperException.NoNodeException ignored) { /* Сервер завершился между чтениями. */ }
            }
            return result;
        });
    }
    public String assigned(String chat) {
        return run(() -> {
            try { return new String(client.getData().forPath(key(chat) + "/assignment"), StandardCharsets.UTF_8); }
            catch (KeeperException.NoNodeException absent) { return null; }
        });
    }
    /** Лабораторная №7: фасад выбирает минимум занятых слотов и резервирует назначение. */
    private void assign(String chat) {
        run(() -> {
            InterProcessMutex lock = new InterProcessMutex(client, root + "/assignment-lock");
            if (!lock.acquire(3, TimeUnit.SECONDS)) throw new IllegalStateException("Назначение занято");
            try {
                List<Worker> workers = workers();
                Map<String, Integer> load = new HashMap<>();
                for (String existing : chats()) {
                    String id = assigned(existing);
                    if (id != null && !existing.equals(chat)) load.merge(id, 1, Integer::sum);
                }
                String previous = assigned(chat);
                if (workers.stream().anyMatch(w -> w.id().equals(previous) && load.getOrDefault(w.id(), 0) < w.capacity())) return null;
                Worker selected = workers.stream().filter(w -> load.getOrDefault(w.id(), 0) < w.capacity())
                        .min(Comparator.<Worker>comparingDouble(w -> (double) load.getOrDefault(w.id(), 0) / w.capacity())
                                .thenComparing(Worker::id))
                        .orElseThrow(() -> new IllegalStateException("Нет сервера со свободными ресурсами"));
                String path = key(chat) + "/assignment";
                byte[] data = selected.id().getBytes(StandardCharsets.UTF_8);
                if (client.checkExists().forPath(path) == null) client.create().forPath(path, data);
                else client.setData().forPath(path, data);
            } finally { lock.release(); }
            return null;
        });
    }
    public Owner owner(String chat) {
        return run(() -> {
            for (String name : client.getChildren().forPath(key(chat) + "/leaders").stream().sorted(Comparator.reverseOrder()).toList()) {
                try {
                    List<String> a = packet(client.getData().forPath(key(chat) + "/leaders/" + name)).values();
                    Owner owner = new Owner(a.get(0), new Address(a.get(1), Integer.parseInt(a.get(2))), Long.parseLong(a.get(3)), a.get(4));
                    Stat candidate = client.checkExists().forPath(owner.candidate());
                    if (candidate != null && candidate.getCzxid() == owner.epoch()
                            && (!mode.equals("manual") || owner.id().equals(assigned(chat)))) return owner;
                } catch (KeeperException.NoNodeException ignored) { }
            }
            return null;
        });
    }
    public void publish(String chat, Owner owner) {
        run(() -> {
            var operations = new ArrayList<org.apache.curator.framework.api.transaction.CuratorOp>();
            operations.add(client.transactionOp().check().withVersion(0).forPath(owner.candidate()));
            if (mode.equals("manual")) {
                Stat stat = new Stat();
                String selected = new String(client.getData().storingStatIn(stat).forPath(key(chat) + "/assignment"), StandardCharsets.UTF_8);
                if (!selected.equals(owner.id())) throw new IllegalStateException("Назначение изменилось");
                operations.add(client.transactionOp().check().withVersion(stat.getVersion()).forPath(key(chat) + "/assignment"));
            }
            operations.add(client.transactionOp().create().withMode(CreateMode.EPHEMERAL).forPath(leaderPath(chat, owner),
                    bytes(Packet.of("OWNER", owner.id(), owner.address().host(), "" + owner.address().port(), "" + owner.epoch(), owner.candidate()))));
            client.transaction().forOperations(operations); return null;
        });
    }
    private String leaderPath(String chat, Owner owner) { return key(chat) + "/leaders/" + String.format(Locale.ROOT, "%020d", owner.epoch()); }
    public void withdraw(String chat, Owner owner) {
        run(() -> {
            try { client.delete().forPath(leaderPath(chat, owner)); }
            catch (KeeperException.NoNodeException ignored) { }
            return null;
        });
    }
    public Owner resolve(String chat) {
        offer(chat);
        Owner existing = owner(chat);
        if (existing != null) return existing;
        var watchers = client.newWatcherRemoveCuratorFramework();
        try {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
        while (System.nanoTime() < deadline) {
            if (mode.equals("manual")) assign(chat);
            CountDownLatch changed = new CountDownLatch(1);
            run(() -> watchers.getChildren().usingWatcher((org.apache.zookeeper.Watcher) event -> changed.countDown()).forPath(key(chat) + "/leaders"));
            Owner owner = owner(chat);
            if (owner != null) return owner;
            try { changed.await(Math.min(TimeUnit.NANOSECONDS.toMillis(Math.max(0, deadline - System.nanoTime())), 250), TimeUnit.MILLISECONDS); }
            catch (InterruptedException error) { Thread.currentThread().interrupt(); throw failure(error); }
        }
        throw new IllegalStateException("Нет свободного обработчика чата: " + chat);
        } finally { watchers.removeWatchers(); }
    }
    private void persistent(String path, byte[] data) throws Exception {
        try { client.create().creatingParentsIfNeeded().forPath(path, data); }
        catch (KeeperException.NodeExistsException ignored) { }
    }
    private static byte[] bytes(Packet packet) throws IOException {
        var output = new ByteArrayOutputStream(); packet.writeTo(output); return output.toByteArray();
    }
    private static Packet packet(byte[] bytes) throws IOException { return Packet.readFrom(new ByteArrayInputStream(bytes)); }
    private static IllegalStateException failure(Exception error) {
        if (error instanceof InterruptedException) Thread.currentThread().interrupt();
        return new IllegalStateException("Ошибка координации ZooKeeper", error);
    }
    private static <T> T run(Task<T> task) {
        try { return task.run(); } catch (RuntimeException error) { throw error; } catch (Exception error) { throw failure(error); }
    }
    @FunctionalInterface private interface Task<T> { T run() throws Exception; }
    @Override public void close() { client.close(); }
}
