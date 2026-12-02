import model.UserState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import repository.H2ChatRepository;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Instant;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class StorageFenceTest {
    @TempDir Path directory;

    @Test
    void migrationPreservesOldCountersAndEpochSurvivesRestart() throws Exception {
        Path path = directory.resolve("migration");
        try (var connection = DriverManager.getConnection("jdbc:h2:file:" + path, "sa", "");
             var statement = connection.createStatement()) {
            statement.executeUpdate("CREATE TABLE chat_stats(id INT PRIMARY KEY, requests BIGINT, notifications BIGINT)");
            statement.executeUpdate("INSERT INTO chat_stats VALUES(1, 7, 11)");
        }
        try (var repository = new H2ChatRepository(path)) { repository.claimEpoch(23); }
        try (var repository = new H2ChatRepository(path)) {
            assertEquals(7, repository.getMetrics().getRequestsCount());
            assertEquals(11, repository.getMetrics().getNotificationsCount());
            assertThrows(IllegalStateException.class, repository::begin);
            assertThrows(IllegalStateException.class, () -> repository.claimEpoch(22));
            repository.useEpoch(23); repository.begin(); repository.commit();
            assertEquals(8, repository.getMetrics().getRequestsCount());
        }
    }

    @Test
    void newEpochWaitsForOldTransactionAndThenRejectsOldWriter() throws Exception {
        Path path = directory.resolve("fence");
        ExecutorService pool = Executors.newSingleThreadExecutor();
        CountDownLatch started = new CountDownLatch(1), installed = new CountDownLatch(1);
        try (var old = new H2ChatRepository(path); var next = new H2ChatRepository(path)) {
            old.claimEpoch(1); old.useEpoch(1); old.begin();
            old.saveUser(new UserState("Анна", true, Instant.now(), true));
            Future<?> claim = pool.submit(() -> { started.countDown(); next.claimEpoch(2); installed.countDown(); });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertFalse(installed.await(100, TimeUnit.MILLISECONDS));
            old.commit(); claim.get(5, TimeUnit.SECONDS);
            assertThrows(IllegalStateException.class, old::begin);
            next.useEpoch(2); next.begin(); assertNotNull(next.findUser("Анна")); next.rollback();
        } finally { pool.shutdownNow(); assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS)); }
    }
}
