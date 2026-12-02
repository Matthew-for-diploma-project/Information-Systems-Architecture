package distributed;

import model.ChatServer;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.leader.LeaderLatch;
import org.apache.curator.framework.recipes.leader.LeaderLatchListener;
import org.apache.curator.framework.state.ConnectionState;
import java.io.IOException;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Обрабатывающий сервер сам резервирует слот и вступает в выборы для ключа. */
public final class ZkWorker implements AutoCloseable {
    private final ZkRegistry registry;
    private final Map<String, ZkRegistry.Address> stores;
    private final String id = UUID.randomUUID().toString();
    private final int capacity;
    private final ScheduledThreadPoolExecutor events = new ScheduledThreadPoolExecutor(1);
    private final Map<String, LeaderLatch> votes = new ConcurrentHashMap<>();
    private final Map<String, ZkRegistry.Owner> active = new ConcurrentHashMap<>();
    private final AtomicBoolean queued = new AtomicBoolean();
    private Wire.Server server;
    private CuratorCache cache;
    private ZkRegistry.Address address;
    private volatile boolean available = true, closed;

    public ZkWorker(String connect, String mode, Map<String, ZkRegistry.Address> stores,
                    int capacity, String bind, int port, String advertisedHost) throws Exception {
        if (capacity < 0) throw new IllegalArgumentException("Число слотов не может быть отрицательным");
        this.capacity = capacity; this.stores = Map.copyOf(stores);
        registry = new ZkRegistry(connect, mode);
        events.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        try {
            server = new Wire.Server(bind, port, socket -> Wire.serve(socket, this::handle));
            address = new ZkRegistry.Address(advertisedHost == null ? localAddress(connect) : advertisedHost, server.port());
            registry.client().getConnectionStateListenable().addListener((client, state) -> {
                available = state == ConnectionState.CONNECTED || state == ConnectionState.RECONNECTED;
                signal();
            });
            registry.register(new ZkRegistry.Worker(id, address, capacity, 0));
            cache = CuratorCache.build(registry.client(), registry.root());
            cache.listenable().addListener((type, oldData, data) -> signal());
            cache.start(); signal();
        } catch (Exception error) { close(); throw error; }
    }
    public String id() { return id; }
    public int port() { return server.port(); }
    public ZkRegistry registry() { return registry; }
    private void signal() {
        if (!closed && queued.compareAndSet(false, true)) {
            try { events.execute(() -> { queued.set(false); reconcile(); }); }
            catch (RejectedExecutionException ignored) { queued.set(false); }
        }
    }
    private void reconcile() {
        if (closed) return;
        try {
            if (!available || !registry.connected()) {
                for (LeaderLatch vote : votes.values()) vote.close();
                votes.clear(); return;
            }
            // После потери сессии старое лидерство больше не используется.
            for (String chat : List.copyOf(active.keySet())) {
                LeaderLatch vote = votes.get(chat);
                if (vote == null || !vote.hasLeadership()) release(chat);
            }
            for (String chat : registry.chats()) {
                if (!stores.containsKey(chat)) continue;
                ZkRegistry.Owner owner = registry.owner(chat);
                boolean selected = !registry.mode().equals("manual") || id.equals(registry.assigned(chat));
                if (!selected || (owner != null && !owner.id().equals(id))) {
                    release(chat); continue;
                }
                if (owner == null && !votes.containsKey(chat) && votes.size() < capacity) {
                    // Слот учитывает и активную обработку, и ещё не завершённое голосование.
                    LeaderLatch vote = new LeaderLatch(registry.client(), registry.key(chat) + "/candidates", id);
                    votes.put(chat, vote);
                    vote.addListener(new LeaderLatchListener() {
                        @Override public void isLeader() { signal(); }
                        @Override public void notLeader() { signal(); }
                    });
                    try { vote.start(); } catch (Exception error) { votes.remove(chat); vote.close(); throw error; }
                }
                LeaderLatch vote = votes.get(chat);
                // create мог выполниться, даже если его ответ потерялся при обрыве связи.
                if (owner != null && owner.id().equals(id) && vote != null && vote.hasLeadership()
                        && owner.candidate().equals(vote.getOurPath())) active.put(chat, owner);
                if (owner == null && vote != null && vote.hasLeadership()) activate(chat, vote);
            }
            registry.register(new ZkRegistry.Worker(id, address, capacity, votes.size()));
        } catch (Exception error) {
            // Watcher обслуживает новые ключи; задержка нужна только для восстановления после ошибки связи/БД.
            if (!closed) events.schedule(this::reconcile, 300, TimeUnit.MILLISECONDS);
        }
    }
    private void activate(String chat, LeaderLatch vote) throws Exception {
        String path = vote.getOurPath();
        if (path == null) return;
        var stat = registry.client().checkExists().forPath(path);
        if (stat == null) return;
        ZkRegistry.Owner owner = new ZkRegistry.Owner(id, address, stat.getCzxid(), path);
        ZkRegistry.Address store = stores.get(chat);
        // Новый токен запрещает старому обработчику менять БД даже при сетевом разделении.
        Wire.call(store.host(), store.port(), Packet.of("CLAIM", "" + owner.epoch()));
        if (closed || !available || !vote.hasLeadership()) return;
        active.put(chat, owner);
        try { registry.publish(chat, owner); }
        catch (Exception error) { active.remove(chat, owner); throw error; }
    }
    private void release(String chat) throws IOException {
        ZkRegistry.Owner owner = active.remove(chat);
        if (owner != null && registry.connected()) registry.withdraw(chat, owner);
        LeaderLatch vote = votes.remove(chat);
        if (vote != null) vote.close();
    }
    private Packet handle(Packet request) {
        if (closed || !available || !registry.connected()) throw new IllegalStateException("Нет связи с ZooKeeper");
        if (request.operation().equals("WORKER_HEALTH")) return Packet.of("OK");
        String chat = request.chat().isEmpty() ? ShardRouter.DEFAULT_CHAT : request.chat();
        ZkRegistry.Owner owner = active.get(chat);
        LeaderLatch vote = votes.get(chat);
        if (owner == null || vote == null || !vote.hasLeadership()) throw new IllegalStateException("Этот сервер не обработчик чата");
        ZkRegistry.Address store = stores.get(chat);
        try (var service = new ChatServer(new BusinessMain.RemoteRepository(store.host(), store.port(), owner.epoch()))) {
            return Wire.dispatch(service, request);
        }
    }
    public static Map<String, ZkRegistry.Address> stores(String configuration) {
        Map<String, ZkRegistry.Address> result = new LinkedHashMap<>();
        for (String item : configuration.split(",", -1)) {
            String[] entry = item.split("=", -1);
            if (entry.length != 2) throw new IllegalArgumentException("Неверное назначение хранилища");
            ChatServer.validateName(entry[0]);
            if (result.putIfAbsent(entry[0], ZkRegistry.Address.parse(entry[1])) != null) throw new IllegalArgumentException("Повторный чат");
        }
        if (!result.containsKey(ShardRouter.DEFAULT_CHAT)) throw new IllegalArgumentException("Нужен чат «Общий»");
        if (new HashSet<>(result.values()).size() != result.size()) throw new IllegalArgumentException("Хранилища чатов должны различаться");
        return result;
    }
    /** Выбирается адрес интерфейса общей сети с ZooKeeper, а не случайная сеть БД. */
    private static String localAddress(String connect) throws Exception {
        byte[] target = InetAddress.getByName(ZkRegistry.Address.parse(connect.split(",")[0]).host()).getAddress();
        for (NetworkInterface network : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            for (var address : network.getInterfaceAddresses()) {
                byte[] local = address.getAddress().getAddress();
                if (local.length != target.length) continue;
                int bits = address.getNetworkPrefixLength(); boolean same = true;
                for (int bit = 0; bit < bits; bit++) {
                    if (((local[bit / 8] ^ target[bit / 8]) & (1 << (7 - bit % 8))) != 0) { same = false; break; }
                }
                if (same) return address.getAddress().getHostAddress();
            }
        }
        throw new IllegalStateException("Укажите WORKER_ADVERTISE_HOST для сети фасада");
    }
    public static void main(String[] args) throws Exception {
        try (var worker = new ZkWorker(Wire.env("ZOOKEEPER_CONNECT", "zookeeper:2181"), Wire.env("ASSIGNMENT_MODE", "election"),
                stores(Wire.env("CHAT_STORES", "Общий=storage:6002,Учёба=storage-study:6002")),
                Integer.parseInt(Wire.env("MAX_CHATS", "1")), Wire.env("BIND_HOST", "0.0.0.0"),
                Integer.parseInt(Wire.env("BUSINESS_PORT", "6001")), System.getenv("WORKER_ADVERTISE_HOST"))) {
            Runtime.getRuntime().addShutdownHook(new Thread(worker::close));
            new CountDownLatch(1).await();
        }
    }
    @Override public synchronized void close() {
        if (closed) return; closed = true;
        try { if (server != null) server.close(); }
        finally {
            if (cache != null) cache.close();
            events.shutdown();
            try { if (!events.awaitTermination(15, TimeUnit.SECONDS)) throw new IllegalStateException("Поток выборов не остановился"); }
            catch (InterruptedException error) { Thread.currentThread().interrupt(); }
            finally {
                for (LeaderLatch vote : votes.values()) { try { vote.close(); } catch (IOException ignored) { } }
                registry.close();
            }
        }
    }
}
