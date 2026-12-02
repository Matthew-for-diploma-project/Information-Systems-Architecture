package distributed;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Фасад предлагает ключ, затем использует опубликованный обработчиками результат. */
public final class ZkRouter implements Function<Packet, Packet>, AutoCloseable {
    private final ZkRegistry registry;
    private final ShardRouter router;

    public ZkRouter(String connect, String mode, List<String> chats) {
        registry = new ZkRegistry(connect, mode);
        try {
            Map<String, Function<Packet, Packet>> backends = new LinkedHashMap<>();
            for (String chat : chats) {
                if (backends.putIfAbsent(chat, request -> {
                    ZkRegistry.Owner owner = registry.resolve(chat);
                    return Wire.call(owner.address().host(), owner.address().port(),
                            new Packet(request.operation(), request.values(), chat));
                }) != null) throw new IllegalArgumentException("Повторный чат");
            }
            router = new ShardRouter(backends);
        } catch (RuntimeException error) { registry.close(); throw error; }
    }
    public ZkRegistry registry() { return registry; }
    @Override public Packet apply(Packet request) { return router.apply(request); }
    @Override public void close() { registry.close(); }
}
