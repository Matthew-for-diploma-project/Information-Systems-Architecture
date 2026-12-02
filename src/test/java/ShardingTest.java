import com.google.protobuf.CodedInputStream;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import distributed.Packet;
import distributed.ShardRouter;
import model.ChatFacade;
import model.ChatServer;
import model.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

class ShardingTest {
    @TempDir Path directory;

    @Test
    void chatNameAlwaysSelectsItsAssignedShard() {
        List<String> calls = new ArrayList<>();
        Map<String, Function<Packet, Packet>> backends = new LinkedHashMap<>();
        for (String chat : List.of("Общий", "Учёба")) {
            backends.put(chat, request -> {
                assertEquals(Packet.of("SEND", "Анна", "Привет"), request);
                calls.add(chat);
                return Packet.of("OK", chat);
            });
        }
        ChatFacade facade = new ChatFacade(new ShardRouter(backends));
        for (int i = 0; i < 3; i++) {
            assertEquals(List.of("OK", "Учёба"), facade.handle(List.of("CHAT", "Учёба", "SEND", "Анна", "Привет")));
        }
        assertEquals(List.of("Учёба", "Учёба", "Учёба"), calls);
        assertEquals(List.of("OK", "Общий"), facade.handle(List.of("SEND", "Анна", "Привет")));
        assertEquals(List.of("OK", "Общий"), facade.handle(List.of("CHAT", "Общий", "SEND", "Анна", "Привет")));
    }

    @Test
    void invalidChatRequestsNeverReachBusiness() {
        Function<Packet, Packet> unexpected = request -> { fail("Запрос дошёл до шарда"); return null; };
        ChatFacade facade = new ChatFacade(new ShardRouter(Map.of("Общий", unexpected)));
        for (List<String> command : List.of(List.of("CHAT"), List.of("CHAT", "Общий"),
                List.of("CHAT", " ", "USERS"), List.of("CHAT", "Нет такого чата", "USERS"),
                List.of("CHAT", "Общий", "CHAT", "Общий", "USERS"), List.of("CHAT", "Общий", "BEGIN"),
                List.of("CHAT", "Общий", "DISCONNECT_ALL", "Анна"), List.of("CHAT", "Общий", "METRICS"),
                List.of("CHAT", "Общий", "SEND", "Анна", " "), Arrays.asList("CHAT", "Общий", null))) {
            assertThrows(IllegalArgumentException.class, () -> facade.handle(command));
        }
    }

    @Test
    void globalRequestsCombineResponsesFromEveryShard() {
        List<String> calls = new ArrayList<>();
        Map<String, Function<Packet, Packet>> backends = new LinkedHashMap<>();
        backends.put("Общий", request -> {
            calls.add("Общий:" + request.operation());
            return request.operation().equals("METRICS") ? Packet.of("OK", "10", "20") : Packet.of("OK", "1");
        });
        backends.put("Учёба", request -> {
            calls.add("Учёба:" + request.operation());
            return request.operation().equals("METRICS") ? Packet.of("OK", "3", "4") : Packet.of("OK", "1");
        });
        ShardRouter router = new ShardRouter(backends);
        assertEquals(Packet.of("OK", "13", "24"), router.apply(Packet.of("METRICS")));
        assertEquals(Packet.of("OK", "2"), router.apply(Packet.of("DISCONNECT_ALL", "Анна")));
        assertEquals(List.of("Общий:METRICS", "Учёба:METRICS", "Общий:DISCONNECT_ALL", "Учёба:DISCONNECT_ALL"), calls);
    }

    @Test
    void unavailableShardDoesNotProducePartialSuccessOrFallback() {
        List<String> calls = new ArrayList<>();
        Map<String, Function<Packet, Packet>> backends = new LinkedHashMap<>();
        backends.put("Общий", request -> { calls.add("Общий"); return Packet.of("OK", "1"); });
        backends.put("Учёба", request -> { calls.add("Учёба"); return Packet.of("ERROR", "STATE", "Нет связи"); });
        ShardRouter router = new ShardRouter(backends);
        assertThrows(IllegalStateException.class, () -> router.apply(Packet.of("DISCONNECT_ALL", "Анна")));
        assertEquals(List.of("Общий", "Учёба"), calls);
        calls.clear();
        assertThrows(IllegalStateException.class, () -> router.apply(new Packet("CONNECT", List.of("Анна"), "Учёба")));
        assertEquals(List.of("Учёба"), calls);
    }

    @Test
    void configurationRejectsAmbiguousOrInvalidAssignments() {
        for (String value : List.of("", "Учёба=study:6001", "Общий=host:6001,Общий=other:6001",
                "Общий=host", "Общий=host:0", "Общий=host:65536", "Общий=host:6001,",
                "Общий=host:6001,Учёба=host:6001")) {
            assertThrows(IllegalArgumentException.class, () -> ShardRouter.fromConfiguration(value));
        }
        assertDoesNotThrow(() -> ShardRouter.fromConfiguration("Общий=business:6001,Учёба=business-study:6001"));
    }

    @Test
    void protobufPreservesChatAndAcceptsOldPackets() throws Exception {
        var type = DescriptorProtos.DescriptorProto.newBuilder().setName("Packet");
        for (int number = 1; number <= 3; number++) {
            type.addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                    .setName(List.of("operation", "values", "chat").get(number - 1)).setNumber(number)
                    .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                    .setLabel(number == 2 ? DescriptorProtos.FieldDescriptorProto.Label.LABEL_REPEATED
                            : DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL));
        }
        var schema = DescriptorProtos.FileDescriptorProto.newBuilder().setName("chat.proto").setSyntax("proto3")
                .addMessageType(type).build();
        var descriptor = Descriptors.FileDescriptor.buildFrom(schema, new Descriptors.FileDescriptor[0]).findMessageTypeByName("Packet");
        Packet source = new Packet("SEND", List.of("Анна", "Привет\n\t\\\0"), "Учёба");
        var output = new ByteArrayOutputStream(); source.writeTo(output);
        var input = new ByteArrayInputStream(output.toByteArray());
        int length = CodedInputStream.readRawVarint32(input.read(), input);
        var decoded = DynamicMessage.parseFrom(descriptor, input.readNBytes(length));
        assertEquals("Учёба", decoded.getField(descriptor.findFieldByNumber(3)));
        output.reset(); decoded.writeDelimitedTo(output);
        assertEquals(source, Packet.readFrom(new ByteArrayInputStream(output.toByteArray())));
        output.reset(); Packet.of("CONNECT", "Анна").writeTo(output);
        assertEquals(Packet.of("CONNECT", "Анна"), Packet.readFrom(new ByteArrayInputStream(output.toByteArray())));
    }

    @Test
    void localDisconnectAllIsIdempotentAndPreservesPendingNotifications() {
        try (var chat = new ChatServer(directory.resolve("local"))) {
            chat.connect("Анна"); chat.connect("Борис");
            Message message = chat.sendMessage("Анна", "Сохранить уведомление");
            var before = chat.getUserState("Анна");
            assertEquals(1, chat.disconnectAll("Анна"));
            assertEquals(0, chat.disconnectAll("Анна"));
            assertEquals(0, chat.disconnectAll("Не зарегистрирован"));
            var after = chat.getUserState("Анна");
            assertFalse(after.online());
            assertEquals(before.lastConnected(), after.lastConnected());
            assertEquals(before.notificationsEnabled(), after.notificationsEnabled());
            assertTrue(chat.getUserState("Борис").online());
            chat.connect("Анна");
            assertEquals(List.of(message), chat.readNotifications("Анна"));
        }
    }
}
