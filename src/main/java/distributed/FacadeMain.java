package distributed;

import model.ChatFacade;
import model.TcpChatServer;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;

/** Единственный внешний вход. Сохраняет текстовый TCP-протокол работы №4. */
public final class FacadeMain {
    private FacadeMain() { }
    public static TcpChatServer start(String businessHost, int businessPort, String host, int port) throws IOException {
        return start(ShardRouter.fromConfiguration("Общий=" + businessHost + ":" + businessPort), host, port);
    }
    public static TcpChatServer start(ShardRouter router, String host, int port) throws IOException {
        return new TcpChatServer(new ChatFacade(router), host, port);
    }
    public static void main(String[] args) throws Exception {
        String fallback = "Общий=" + Wire.env("BUSINESS_HOST", "business") + ":" + Wire.env("BUSINESS_PORT", "6001");
        try (var server = start(ShardRouter.fromConfiguration(Wire.env("CHAT_SHARDS", fallback)),
                Wire.env("BIND_HOST", "0.0.0.0"), Integer.parseInt(Wire.env("FACADE_PORT", "5555")))) {
            Runtime.getRuntime().addShutdownHook(new Thread(server::close));
            new CountDownLatch(1).await();
        }
    }
}
