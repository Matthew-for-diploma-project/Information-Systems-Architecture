package distributed;

import model.ChatServer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Один чат закреплён за одним business/storage/database-шардом. */
public final class ShardRouter implements Function<Packet, Packet> {
    public static final String DEFAULT_CHAT = "Общий";
    private final Map<String, Function<Packet, Packet>> shards;

    public ShardRouter(Map<String, Function<Packet, Packet>> shards) {
        if (!shards.containsKey(DEFAULT_CHAT)) throw new IllegalArgumentException("Нужен шард чата «Общий»");
        shards.forEach((name, handler) -> {
            ChatServer.validateName(name);
            java.util.Objects.requireNonNull(handler);
        });
        this.shards = Collections.unmodifiableMap(new LinkedHashMap<>(shards));
    }

    /** Формат: Общий=business:6001,Учёба=business-study:6001. Порядок стабилен. */
    public static ShardRouter fromConfiguration(String configuration) {
        Map<String, Function<Packet, Packet>> shards = new LinkedHashMap<>();
        java.util.Set<String> addresses = new java.util.HashSet<>();
        for (String item : configuration.split(",", -1)) {
            String[] entry = item.split("=", -1);
            if (entry.length != 2) throw new IllegalArgumentException("Неверная запись шарда: " + item);
            String chat = entry[0].trim();
            String address = entry[1].trim();
            int colon = address.lastIndexOf(':');
            if (colon < 1) throw new IllegalArgumentException("Укажите host:port для шарда");
            String host = address.substring(0, colon);
            int port = Integer.parseInt(address.substring(colon + 1));
            if (port < 1 || port > 65535) throw new IllegalArgumentException("Неверный порт шарда");
            if (!addresses.add(host + ":" + port)) throw new IllegalArgumentException("Чаты должны иметь разные шарды");
            if (shards.putIfAbsent(chat, packet -> Wire.call(host, port, packet)) != null) {
                throw new IllegalArgumentException("Повторное имя чата: " + chat);
            }
        }
        return new ShardRouter(shards);
    }

    @Override
    public Packet apply(Packet request) {
        String chat = request.chat().isEmpty() ? DEFAULT_CHAT : request.chat();
        Function<Packet, Packet> shard = shards.get(chat);
        if (shard == null) throw new IllegalArgumentException("Неизвестный чат: " + chat);
        Packet local = new Packet(request.operation(), request.values());
        if (request.operation().equals("METRICS")) {
            long requests = 0, notifications = 0;
            for (var backend : shards.values()) {
                List<String> values = Wire.checked(backend.apply(local)).values();
                requests += Long.parseLong(values.get(0));
                notifications += Long.parseLong(values.get(1));
            }
            return Packet.of("OK", "" + requests, "" + notifications);
        }
        if (request.operation().equals("DISCONNECT_ALL")) {
            ChatServer.validateName(request.values().get(0));
            int disconnected = 0;
            for (var backend : shards.values()) {
                disconnected += Integer.parseInt(Wire.checked(backend.apply(local)).values().get(0));
            }
            return Packet.of("OK", "" + disconnected);
        }
        return Wire.checked(shard.apply(local));
    }
}
