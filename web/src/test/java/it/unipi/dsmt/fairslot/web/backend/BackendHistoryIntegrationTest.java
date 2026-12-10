package it.unipi.dsmt.fairslot.web.backend;

import it.unipi.dsmt.fairslot.web.db.Database;
import it.unipi.dsmt.fairslot.web.db.HistoryDao;
import it.unipi.dsmt.fairslot.web.db.UserDao;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Week 4, async history to SQL, end to end: the real Erlang back-end (backend/, one node)
 * queues booking history, sends it to this JVM's {@code history} mailbox, and
 * {@link HistoryDao} writes it to H2. Skipped when {@code erl} or the compiled back-end
 * ({@code rebar3 compile} in backend/) is missing.
 *
 * <p>Both nodes use the host {@code localhost}, so the test also runs on machines whose
 * host name does not resolve.
 */
class BackendHistoryIntegrationTest {

    static final long HOUR = 3_600_000L;
    static final String COOKIE = "fairslot-hist-" + System.nanoTime();

    static Process erl;
    static JInterfaceBackend backend;
    static HistoryDao history;

    @BeforeAll
    static void start() throws Exception {
        Path ebin = Path.of("..", "backend", "_build", "default", "lib", "fairslot", "ebin").toAbsolutePath().normalize();
        Assumptions.assumeTrue(onPath("erl") && Files.isRegularFile(ebin.resolve("fairslot_app.beam")),
                "erl or the compiled back-end (rebar3 compile in backend/) missing: skipping");

        String erlNode = "fs_hist_" + ProcessHandle.current().pid() + "@localhost";
        erl = new ProcessBuilder("erl", "-sname", erlNode, "-setcookie", COOKIE, "-noshell", "-pa", ebin.toString(),
                "-fairslot", "history_flush_ms", "100",
                "-eval", "{ok, _} = application:ensure_all_started(fairslot)")
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();

        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";
        Database db = new Database(url, "sa", "");
        db.initSchema();
        new UserDao(db).create("alice", "Alice", "h", "student");
        history = new HistoryDao(db);

        long deadline = System.currentTimeMillis() + 20_000;
        while (backend == null) {
            try {
                backend = new JInterfaceBackend("fs_web_hist_" + ProcessHandle.current().pid() + "@localhost",
                        COOKIE, List.of(erlNode), 2000);
            } catch (IOException e) {
                waitOrFail(deadline, e);   // EPMD is started by erl
            }
        }
        backend.setHistoryWriter(history::record);
        while (true) {
            try {
                backend.refreshPartitionMap();
                break;
            } catch (BackendException e) {
                waitOrFail(deadline, e);
            }
        }
    }

    @AfterAll
    static void stop() throws Exception {
        if (backend != null) {
            backend.close();
        }
        if (erl != null) {
            erl.destroy();
            erl.waitFor(5, TimeUnit.SECONDS);
            erl.destroyForcibly();
        }
    }

    @Test
    void bookingsReachBookingHistory() throws Exception {
        long slot = (System.currentTimeMillis() / (24 * HOUR) + 1) * 24 * HOUR + 10 * HOUR;   // tomorrow 10:00 UTC
        String hold = (String) backend.call(id(), "alice", Op.hold("room:B1-101", slot)).get("hold_id");
        String booking = (String) backend.call(id(), "alice", Op.confirm(hold)).get("booking_id");

        await(() -> history.forUser("alice").equals(
                List.of(new HistoryDao.Entry(booking, "room:B1-101", slot, "booked"))));

        assertEquals(Map.of(), backend.call(id(), "alice", Op.cancel(booking)));
        await(() -> history.forUser("alice").equals(
                List.of(new HistoryDao.Entry(booking, "room:B1-101", slot, "cancelled"))));

        // a booking of a user the web database does not know is acked and skipped, not retried forever
        String h2 = (String) backend.call(id(), "ghost", Op.hold("equip:proj-01", slot)).get("hold_id");
        backend.call(id(), "ghost", Op.confirm(h2));
        Thread.sleep(500);
        assertTrue(history.forUser("ghost").isEmpty());
    }

    static String id() {
        return UUID.randomUUID().toString();
    }

    static void await(BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("history not written in time: " + history.forUser("alice"));
            }
            Thread.sleep(100);
        }
    }

    private static void waitOrFail(long deadline, Exception cause) throws InterruptedException {
        if (System.currentTimeMillis() > deadline) {
            throw new AssertionError("Erlang back-end did not come up", cause);
        }
        Thread.sleep(300);
    }

    private static boolean onPath(String exe) {
        String path = System.getenv("PATH");
        if (path == null) {
            return false;
        }
        for (String dir : path.split(File.pathSeparator)) {
            if (Files.isExecutable(Path.of(dir, exe)) || Files.isExecutable(Path.of(dir, exe + ".exe"))) {
                return true;
            }
        }
        return false;
    }
}
