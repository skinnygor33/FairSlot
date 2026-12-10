package it.unipi.dsmt.fairslot.web.backend;

import com.ericsson.otp.erlang.OtpErlangAtom;
import com.ericsson.otp.erlang.OtpErlangBinary;
import com.ericsson.otp.erlang.OtpErlangLong;
import com.ericsson.otp.erlang.OtpErlangMap;
import com.ericsson.otp.erlang.OtpErlangObject;
import com.ericsson.otp.erlang.OtpErlangPid;
import com.ericsson.otp.erlang.OtpErlangTuple;
import com.ericsson.otp.erlang.OtpMbox;
import com.ericsson.otp.erlang.OtpNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Failover seen from the web tier: a partition_moved event makes the requests waiting on the
 * old owner go to the new owner at once, without waiting for the 5 s timeout.
 *
 * <p>The two "Erlang" nodes are JInterface nodes in this JVM playing the gateway, so the test
 * does not need the real back-end. It only needs EPMD (started through {@code erl}).
 *
 * <pre>
 * node A owns p1 (room:B1-101)          node B owns p2 (room:B2-201) and is the coordinator
 *          and p3 (equip:proj-01)
 * </pre>
 */
class PartitionMovedRerouteTest {

    static final String COOKIE = "fairslot-rr-" + System.nanoTime();
    static final long TIMEOUT_MS = 5000;
    static final String ROOM_A = "room:B1-101";
    static final String ROOM_B = "room:B2-201";
    static final String EQUIP_A = "equip:proj-01";
    static final long SLOT = 1_795_680_000_000L;

    static FakeGateway a;
    static FakeGateway b;
    JInterfaceBackend backend;

    @BeforeAll
    static void startFakeNodes() throws Exception {
        Assumptions.assumeTrue(onPath("erl"), "Erlang not installed: skipping (EPMD is needed)");
        long pid = ProcessHandle.current().pid();
        // `@localhost`: the machine's host name may not resolve (e.g. on macOS)
        a = new FakeGateway(newNode("fs_rr_a_" + pid + "@localhost"));
        b = new FakeGateway(newNode("fs_rr_b_" + pid + "@localhost"));
        // Before the failover both nodes agree: epoch 1, p1 and p3 on A, p2 on B, coordinator B.
        Map<String, String> partitions = Map.of("p1", a.name(), "p2", b.name(), "p3", a.name());
        a.map = partitionMap(1, b.name(), partitions);
        b.map = partitionMap(1, b.name(), partitions);
    }

    @AfterAll
    static void stopFakeNodes() {
        if (a != null) {
            a.close();
        }
        if (b != null) {
            b.close();
        }
    }

    @BeforeEach
    void startBackend() throws Exception {
        a.reset();
        b.reset();
        backend = new JInterfaceBackend("fs_rr_web_" + System.nanoTime() + "@localhost", COOKIE, List.of(a.name(), b.name()), TIMEOUT_MS);
        backend.refreshPartitionMap();
        a.requests.clear();
        b.requests.clear();
    }

    @AfterEach
    void stopBackend() {
        backend.close();
    }

    @Test
    void requestWaitingOnOldOwnerIsResentAtOnce() throws Exception {
        a.silent = true;   // A is dying: it takes the request and never answers
        long t0 = System.currentTimeMillis();
        CompletableFuture<Map<String, Object>> hold = CompletableFuture.supplyAsync(() -> call("rr-1", ROOM_A));

        Received first = a.requests.poll(2, TimeUnit.SECONDS);
        assertNotNull(first, "request never reached the old owner");
        a.pushEvent(backend.nodeName(), 2, "p1", b.name());

        Map<String, Object> result = hold.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        long elapsed = System.currentTimeMillis() - t0;
        assertEquals("h-" + b.name(), result.get("hold_id"));
        Received resent = b.requests.poll(1, TimeUnit.SECONDS);
        assertNotNull(resent);
        assertEquals("rr-1", resent.reqId(), "the resend must keep the request ID");
        assertEquals(2, resent.epoch(), "the resend must carry the new epoch");
        assertTrue(elapsed < 2000, "rerouted after " + elapsed + " ms, should not wait for the timeout");
    }

    @Test
    void laterCallsGoStraightToTheNewOwner() throws Exception {
        a.pushEvent(backend.nodeName(), 2, "p1", b.name());
        waitUntil(() -> backend.partitionMap().epoch() == 2);
        call("rr-2", ROOM_A);
        assertEquals("rr-2", b.requests.poll(1, TimeUnit.SECONDS).reqId());
        assertTrue(a.requests.isEmpty(), "nothing should go to the old owner");
    }

    @Test
    void staleEventIsIgnored() throws Exception {
        a.pushEvent(backend.nodeName(), 2, "p1", b.name());
        waitUntil(() -> backend.partitionMap().epoch() == 2);
        a.pushEvent(backend.nodeName(), 1, "p1", a.name());   // late copy of an old event
        Thread.sleep(200);
        assertEquals(b.name(), backend.partitionMap().nodeFor(ROOM_A));
    }

    @Test
    void severalPartitionsMovedInOneEpoch() throws Exception {
        // The back-end moves every partition of a dead node with one epoch and sends one event
        // per partition, from every node: the second partition must not be dropped as "old".
        a.silent = true;
        long t0 = System.currentTimeMillis();
        CompletableFuture<Map<String, Object>> hold = CompletableFuture.supplyAsync(() -> call("rr-4", EQUIP_A));
        assertNotNull(a.requests.poll(2, TimeUnit.SECONDS));
        a.pushEvent(backend.nodeName(), 2, "p1", b.name());
        b.pushEvent(backend.nodeName(), 2, "p1", b.name());   // B's copy of the same event
        b.pushEvent(backend.nodeName(), 2, "p3", b.name());

        hold.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        long elapsed = System.currentTimeMillis() - t0;
        assertEquals(b.name(), backend.partitionMap().nodeFor(ROOM_A));
        assertEquals(b.name(), backend.partitionMap().nodeFor(EQUIP_A));
        assertEquals(2, backend.partitionMap().epoch());
        assertTrue(elapsed < 2000, "rerouted after " + elapsed + " ms, should not wait for the timeout");
    }

    @Test
    void requestsToOtherNodesAreNotResent() throws Exception {
        b.delayMs = 800;   // B is slow but healthy
        CompletableFuture<Map<String, Object>> onB = CompletableFuture.supplyAsync(() -> call("rr-3", ROOM_B));
        assertNotNull(b.requests.poll(2, TimeUnit.SECONDS));
        a.pushEvent(backend.nodeName(), 2, "p1", b.name());   // A's partition moves, not B's
        onB.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        assertTrue(b.requests.isEmpty(), "request on a healthy node was resent: " + b.requests);
    }

    // ------------------------------------------------------------------ helpers

    private Map<String, Object> call(String reqId, String room) {
        try {
            return backend.call(reqId, "alice", Op.hold(room, SLOT));
        } catch (BackendException e) {
            throw new AssertionError(e.reason() + " " + e.detail(), e);
        }
    }

    interface Check {
        boolean ok() throws Exception;
    }

    private static void waitUntil(Check check) throws Exception {
        long deadline = System.currentTimeMillis() + 2000;
        while (!check.ok()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not reached");
            }
            Thread.sleep(20);
        }
    }

    /** OtpNode registers with EPMD on creation; the first {@code erl} we start leaves EPMD running. */
    private static OtpNode newNode(String name) throws Exception {
        try {
            return new OtpNode(name, COOKIE);
        } catch (IOException noEpmd) {
            Process p = new ProcessBuilder("erl", "-sname", "epmd_boot_" + System.nanoTime(), "-noshell",
                    "-eval", "halt().").redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            p.waitFor(20, TimeUnit.SECONDS);
            return new OtpNode(name, COOKIE);
        }
    }

    private static boolean onPath(String exe) {
        String path = System.getenv("PATH");
        if (path == null) {
            return false;
        }
        for (String dir : path.split(File.pathSeparator)) {
            if (new File(dir, exe).canExecute() || new File(dir, exe + ".exe").canExecute()) {
                return true;
            }
        }
        return false;
    }

    static OtpErlangObject partitionMap(long epoch, String coordinator, Map<String, String> partitions) {
        OtpErlangObject[] pk = new OtpErlangObject[partitions.size()];
        OtpErlangObject[] pv = new OtpErlangObject[partitions.size()];
        int i = 0;
        for (Map.Entry<String, String> e : partitions.entrySet()) {
            pk[i] = bin(e.getKey());
            pv[i++] = new OtpErlangAtom(e.getValue());
        }
        OtpErlangMap resources = new OtpErlangMap(new OtpErlangObject[] {bin(ROOM_A), bin(ROOM_B), bin(EQUIP_A)},
                new OtpErlangObject[] {bin("p1"), bin("p2"), bin("p3")});
        return map("epoch", new OtpErlangLong(epoch), "coordinator", new OtpErlangAtom(coordinator),
                "partitions", new OtpErlangMap(pk, pv), "resources", resources);
    }

    static OtpErlangMap map(Object... kv) {
        OtpErlangObject[] keys = new OtpErlangObject[kv.length / 2];
        OtpErlangObject[] values = new OtpErlangObject[kv.length / 2];
        for (int i = 0; i < kv.length; i += 2) {
            keys[i / 2] = new OtpErlangAtom((String) kv[i]);
            values[i / 2] = (OtpErlangObject) kv[i + 1];
        }
        return new OtpErlangMap(keys, values);
    }

    static OtpErlangBinary bin(String s) {
        return new OtpErlangBinary(s.getBytes(StandardCharsets.UTF_8));
    }

    static OtpErlangTuple tuple(OtpErlangObject... elements) {
        return new OtpErlangTuple(elements);
    }

    record Received(String reqId, long epoch, String op) { }

    /** A node whose fairslot_gateway answers like a back-end node would, with knobs for failures. */
    static final class FakeGateway {
        final OtpNode node;
        final OtpMbox mbox;
        final BlockingQueue<Received> requests = new LinkedBlockingQueue<>();
        volatile OtpErlangObject map;
        volatile boolean silent;
        volatile long delayMs;
        private final Thread loop;

        FakeGateway(OtpNode node) {
            this.node = node;
            this.mbox = node.createMbox(JInterfaceBackend.GATEWAY);
            this.loop = new Thread(this::serve, "fake-gateway-" + node.alive());
            loop.setDaemon(true);
            loop.start();
        }

        String name() {
            return node.node();
        }

        void reset() {
            silent = false;
            delayMs = 0;
        }

        void pushEvent(String webNode, long epoch, String partition, String newOwner) {
            mbox.send(JInterfaceBackend.EVENTS_MAILBOX, webNode, tuple(new OtpErlangAtom("fs_event"),
                    new OtpErlangAtom("partition_moved"),
                    map("epoch", new OtpErlangLong(epoch), "partition", bin(partition), "node", new OtpErlangAtom(newOwner))));
        }

        private void serve() {
            while (true) {
                OtpErlangTuple req;
                try {
                    req = (OtpErlangTuple) mbox.receive();
                } catch (Exception closed) {
                    return;
                }
                OtpErlangObject reqId = req.elementAt(1);
                long epoch = ((OtpErlangLong) req.elementAt(2)).longValue();
                OtpErlangPid from = (OtpErlangPid) req.elementAt(3);
                String op = ((OtpErlangAtom) ((OtpErlangTuple) req.elementAt(5)).elementAt(0)).atomValue();
                if (op.equals("partition_map")) {
                    mbox.send(from, tuple(new OtpErlangAtom("fs_reply"), reqId, tuple(new OtpErlangAtom("ok"), map)));
                    continue;
                }
                requests.add(new Received(new String(((OtpErlangBinary) reqId).binaryValue(), StandardCharsets.UTF_8), epoch, op));
                if (silent) {
                    continue;
                }
                OtpErlangObject reply = tuple(new OtpErlangAtom("fs_reply"), reqId,
                        tuple(new OtpErlangAtom("ok"), map("hold_id", bin("h-" + name()))));
                long delay = delayMs;
                new Thread(() -> {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    mbox.send(from, reply);
                }).start();
            }
        }

        void close() {
            mbox.close();
            node.close();
        }
    }
}
