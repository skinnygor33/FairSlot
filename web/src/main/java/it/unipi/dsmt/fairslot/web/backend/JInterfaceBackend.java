package it.unipi.dsmt.fairslot.web.backend;

import com.ericsson.otp.erlang.OtpErlangAtom;
import com.ericsson.otp.erlang.OtpErlangBinary;
import com.ericsson.otp.erlang.OtpErlangDecodeException;
import com.ericsson.otp.erlang.OtpErlangExit;
import com.ericsson.otp.erlang.OtpErlangList;
import com.ericsson.otp.erlang.OtpErlangLong;
import com.ericsson.otp.erlang.OtpErlangMap;
import com.ericsson.otp.erlang.OtpErlangObject;
import com.ericsson.otp.erlang.OtpErlangPid;
import com.ericsson.otp.erlang.OtpErlangTuple;
import com.ericsson.otp.erlang.OtpMbox;
import com.ericsson.otp.erlang.OtpNode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Talks to the Erlang cluster through JInterface: the web tier is a hidden Erlang node
 * that sends {@code {fs_req, ...}} to {@code fairslot_gateway} on the owning node and waits
 * for {@code {fs_reply, ...}} on a mailbox of its own (docs/message-contract.md).
 *
 * <p>Each call uses a fresh mailbox, so concurrent servlet threads never see each other's
 * replies. On a timeout or a routing error it refreshes the partition map and resends once
 * with the same request ID; the back-end's duplicate detection makes that safe. When a
 * {@code partition_moved} event arrives, requests waiting on the old owner are resent to the
 * new one at once, so a failover costs the user the detection time, not an extra timeout.
 *
 * <p>Booking history (async history to SQL): the back-end sends
 * {@code {fs_history, From, [Record]}} to the mailbox {@code history}; once the
 * {@link HistoryWriter} has stored the batch, this node answers {@code {fs_history_ack, [Key]}}
 * to {@code From}. A batch that fails to store is not acked and the back-end resends it.
 */
public class JInterfaceBackend implements BookingBackend {

    static final String GATEWAY = "fairslot_gateway";
    static final String EVENTS_MAILBOX = "events";
    static final String HISTORY_MAILBOX = "history";

    /** Stores a batch of booking history records; throws to leave them unacked. */
    @FunctionalInterface
    public interface HistoryWriter {
        void write(List<Map<String, Object>> records) throws Exception;
    }

    /** Failures of the cluster, not of the booking: worth one resend with a fresh map. */
    private static final Set<String> RETRY_REASONS = Set.of("wrong_owner", "stale_epoch", "no_majority",
            "participant_unavailable", "coordinator_failure", BackendException.UNAVAILABLE);
    private static final Logger LOG = Logger.getLogger(JInterfaceBackend.class.getName());
    /** Wakes a waiting request whose node lost its partition; also returned by {@link #request}. */
    static final OtpErlangAtom REROUTE = new OtpErlangAtom("fs_reroute");
    private static final int MAX_REROUTES = 3;

    private final OtpNode node;
    private final List<String> erlangNodes;
    private final long timeoutMs;
    private final OtpMbox eventsMbox;
    private final Thread eventsThread;
    private final OtpMbox historyMbox;
    private volatile HistoryWriter historyWriter;
    private final List<EventListener> listeners = new CopyOnWriteArrayList<>();
    /** Mailbox of each request waiting for a reply -> the node it was sent to. */
    private final Map<OtpErlangPid, String> inFlight = new ConcurrentHashMap<>();
    private volatile PartitionMap map;
    private volatile String lastNewOwner;
    private volatile boolean closed;

    /**
     * @param webNodeName this node's name, e.g. {@code fairslot_web} (host added by JInterface)
     *                    or {@code fairslot_web@10.0.0.4} for long names
     * @param erlangNodes back-end nodes to ask for the partition map, e.g. {@code fairslot_a@vm1}
     */
    public JInterfaceBackend(String webNodeName, String cookie, List<String> erlangNodes, long timeoutMs)
            throws IOException {
        if (erlangNodes.isEmpty()) {
            throw new IllegalArgumentException("No Erlang nodes configured");
        }
        this.node = new OtpNode(webNodeName, cookie);
        this.erlangNodes = List.copyOf(erlangNodes);
        this.timeoutMs = timeoutMs;
        this.eventsMbox = node.createMbox(EVENTS_MAILBOX);
        this.eventsThread = new Thread(this::receiveEvents, "fairslot-erlang-events");
        this.eventsThread.setDaemon(true);
        this.eventsThread.start();
        this.historyMbox = node.createMbox(HISTORY_MAILBOX);
        Thread historyThread = new Thread(this::receiveHistory, "fairslot-erlang-history");
        historyThread.setDaemon(true);
        historyThread.start();
        LOG.info(() -> "JInterface node " + node.node() + " started; back-end nodes " + this.erlangNodes);
    }

    /** Full name of this Java node, e.g. {@code fairslot_web@myhost}. */
    public String nodeName() {
        return node.node();
    }

    /** The underlying JInterface node (tests and diagnostics). */
    OtpNode otpNode() {
        return node;
    }

    /** Where booking history from the back-end is stored. Until set, history is not acked. */
    public void setHistoryWriter(HistoryWriter writer) {
        this.historyWriter = writer;
    }

    @Override
    public void addEventListener(EventListener listener) {
        listeners.add(listener);
    }

    @Override
    public Map<String, Object> call(String requestId, String userId, Op op) throws BackendException {
        PartitionMap current = partitionMap();
        int retries = 0;
        int reroutes = 0;
        while (true) {
            String target = targetFor(current, op);
            OtpErlangObject reply = request(target, requestId, current.epoch(), userId, op, true);
            if (reply == REROUTE && reroutes++ < MAX_REROUTES) {
                // A partition_moved event already told us the new owner: resend now, same ReqId.
                current = partitionMap();
                continue;
            }
            BackendException last;
            if (reply == null || reply == REROUTE) {
                last = new BackendException(BackendException.UNAVAILABLE, "no reply from " + target);
            } else {
                try {
                    return result(reply);
                } catch (BackendException e) {
                    if (!RETRY_REASONS.contains(e.reason())) {
                        throw e;
                    }
                    last = e;
                }
            }
            if (retries++ >= 1) {
                throw last;
            }
            current = refreshPartitionMap();
        }
    }

    /**
     * Sends one request and waits for its reply; null on timeout or if the node is down.
     * With {@code reroutable}, returns {@link #REROUTE} as soon as a partition_moved event
     * moves {@code target}'s partition away, instead of waiting for the timeout.
     */
    OtpErlangObject request(String target, String requestId, long epoch, String userId, Op op, boolean reroutable) {
        OtpMbox mbox = node.createMbox();
        try {
            if (reroutable) {
                // Register before looking at the map: either the event handler sees this
                // request, or this request sees the map the handler already changed. The
                // target is compared too, because one epoch can move several partitions.
                inFlight.put(mbox.self(), target);
                PartitionMap now = map;
                if (now == null || now.epoch() > epoch || !target.equals(targetFor(now, op))) {
                    return REROUTE;
                }
            }
            OtpErlangObject msg = new OtpErlangTuple(new OtpErlangObject[] {
                    new OtpErlangAtom("fs_req"), binary(requestId), new OtpErlangLong(epoch),
                    mbox.self(), binary(userId), ErlangCodec.encodeOp(op)});
            mbox.send(GATEWAY, target, msg);
            long deadline = System.currentTimeMillis() + timeoutMs;
            long left;
            while ((left = deadline - System.currentTimeMillis()) > 0) {
                OtpErlangObject in = mbox.receive(left);
                if (in == null) {
                    return null;
                }
                if (isReplyTo(in, requestId)) {
                    return ((OtpErlangTuple) in).elementAt(2);
                }
                if (REROUTE.equals(in)) {
                    return REROUTE;
                }
                LOG.warning(() -> "Ignoring unexpected message " + in);
            }
            return null;
        } catch (OtpErlangExit | OtpErlangDecodeException e) {
            LOG.log(Level.WARNING, "Request " + requestId + " to " + target + " failed", e);
            return null;
        } finally {
            inFlight.remove(mbox.self());
            mbox.close();
        }
    }

    /**
     * Where an op goes: the coordinator for bundles, else the owner of the resource. Ops that
     * carry only an ID (confirm, cancel, check-in, offers) have no resource and go to the
     * coordinator, whose gateway forwards them by the partition named in the ID.
     */
    private static String targetFor(PartitionMap m, Op op) {
        return op.name().equals("book_bundle") ? m.coordinator() : m.nodeFor(op.resourceId());
    }

    private static boolean isReplyTo(OtpErlangObject in, String requestId) {
        if (!(in instanceof OtpErlangTuple)) {
            return false;
        }
        OtpErlangTuple t = (OtpErlangTuple) in;
        return t.arity() == 3 && new OtpErlangAtom("fs_reply").equals(t.elementAt(0))
                && binary(requestId).equals(t.elementAt(1));
    }

    /** Turns {@code {ok, Map}} into the map and {@code {error, Reason}} into an exception. */
    static Map<String, Object> result(OtpErlangObject reply) throws BackendException {
        if (reply instanceof OtpErlangTuple && ((OtpErlangTuple) reply).arity() == 2) {
            OtpErlangTuple t = (OtpErlangTuple) reply;
            OtpErlangObject tag = t.elementAt(0);
            if (new OtpErlangAtom("ok").equals(tag) && t.elementAt(1) instanceof OtpErlangMap) {
                return ErlangCodec.decodeMap((OtpErlangMap) t.elementAt(1));
            }
            if (new OtpErlangAtom("error").equals(tag)) {
                Object reason = ErlangCodec.decode(t.elementAt(1));
                if (reason instanceof List && !((List<?>) reason).isEmpty()) {   // {Reason, Detail...}
                    List<?> parts = (List<?>) reason;
                    Object detail = parts.size() == 2 ? parts.get(1) : parts.subList(1, parts.size());
                    throw new BackendException(String.valueOf(parts.get(0)), detail);
                }
                throw new BackendException(String.valueOf(reason));
            }
        }
        throw new BackendException("bad_reply", String.valueOf(reply));
    }

    PartitionMap partitionMap() throws BackendException {
        PartitionMap m = map;
        return m != null ? m : refreshPartitionMap();
    }

    /** Asks the configured nodes, in order, until one answers. */
    synchronized PartitionMap refreshPartitionMap() throws BackendException {
        // After a failover, ask the node that took over first: the old owner may be down
        // and would cost a full timeout.
        Set<String> candidates = new LinkedHashSet<>();
        if (lastNewOwner != null) {
            candidates.add(lastNewOwner);
        }
        candidates.addAll(erlangNodes);
        boolean sawStale = false;
        for (String candidate : candidates) {
            OtpErlangObject reply = request(candidate, "map-" + UUID.randomUUID(), 0, "web", Op.partitionMap(), false);
            if (reply != null) {
                try {
                    PartitionMap fresh = PartitionMap.fromReply(result(reply));
                    PartitionMap known = map;
                    if (known != null && fresh.epoch() < known.epoch()) {
                        LOG.warning(() -> candidate + " has an older map (epoch " + fresh.epoch() + ")");
                        sawStale = true;
                        continue;   // a node that missed the failover: ask the next one
                    }
                    map = fresh;
                    LOG.info(() -> "Partition map epoch " + fresh.epoch() + " from " + candidate);
                    return fresh;
                } catch (BackendException | RuntimeException e) {
                    LOG.log(Level.WARNING, "Bad partition map from " + candidate, e);
                }
            }
        }
        PartitionMap known = map;
        if (sawStale && known != null) {
            return known;   // only stale answers: keep the newer map we already have
        }
        throw new BackendException(BackendException.UNAVAILABLE, "no Erlang node answered " + candidates);
    }

    /** Forwards {@code {fs_event, Type, Map}} messages to the listeners until closed. */
    private void receiveEvents() {
        while (!closed) {
            try {
                OtpErlangObject in = eventsMbox.receive();
                if (in instanceof OtpErlangTuple && ((OtpErlangTuple) in).arity() == 3
                        && new OtpErlangAtom("fs_event").equals(((OtpErlangTuple) in).elementAt(0))
                        && ((OtpErlangTuple) in).elementAt(2) instanceof OtpErlangMap) {
                    OtpErlangTuple t = (OtpErlangTuple) in;
                    String type = ((OtpErlangAtom) t.elementAt(1)).atomValue();
                    Map<String, Object> data = ErlangCodec.decodeMap((OtpErlangMap) t.elementAt(2));
                    if (type.equals("partition_moved")) {
                        onPartitionMoved(data);
                    }
                    for (EventListener l : listeners) {
                        try {
                            l.onEvent(type, data);
                        } catch (RuntimeException e) {
                            LOG.log(Level.WARNING, "Event listener failed on " + type, e);
                        }
                    }
                } else {
                    LOG.warning(() -> "Ignoring unexpected event " + in);
                }
            } catch (OtpErlangExit | OtpErlangDecodeException e) {
                if (!closed) {
                    LOG.log(Level.WARNING, "Events mailbox error", e);
                }
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "Bad event", e);
            }
        }
    }

    /** Stores {@code {fs_history, From, [Record]}} batches and acks them, until closed. */
    private void receiveHistory() {
        while (!closed) {
            try {
                OtpErlangObject in = historyMbox.receive();
                if (!(in instanceof OtpErlangTuple) || ((OtpErlangTuple) in).arity() != 3
                        || !new OtpErlangAtom("fs_history").equals(((OtpErlangTuple) in).elementAt(0))
                        || !(((OtpErlangTuple) in).elementAt(1) instanceof OtpErlangPid)
                        || !(((OtpErlangTuple) in).elementAt(2) instanceof OtpErlangList)) {
                    LOG.warning(() -> "Ignoring unexpected history message " + in);
                    continue;
                }
                OtpErlangTuple t = (OtpErlangTuple) in;
                HistoryWriter writer = historyWriter;
                if (writer == null) {
                    continue;   // not ready: the back-end resends
                }
                List<OtpErlangObject> keys = new ArrayList<>();
                List<Map<String, Object>> records = new ArrayList<>();
                for (OtpErlangObject r : ((OtpErlangList) t.elementAt(2)).elements()) {
                    OtpErlangMap m = (OtpErlangMap) r;
                    keys.add(m.get(new OtpErlangAtom("key")));
                    records.add(ErlangCodec.decodeMap(m));
                }
                try {
                    writer.write(records);
                } catch (Exception e) {
                    LOG.log(Level.WARNING, "Cannot store " + records.size() + " history records; the back-end will resend", e);
                    continue;
                }
                historyMbox.send((OtpErlangPid) t.elementAt(1), new OtpErlangTuple(new OtpErlangObject[] {
                        new OtpErlangAtom("fs_history_ack"), new OtpErlangList(keys.toArray(new OtpErlangObject[0]))}));
            } catch (OtpErlangExit | OtpErlangDecodeException e) {
                if (!closed) {
                    LOG.log(Level.WARNING, "History mailbox error", e);
                }
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "Bad history message", e);
            }
        }
    }

    /**
     * Failover (contract §5, {@code #{epoch, partition, node}}): applies the move to the map
     * and wakes the requests waiting on the old owner, so they are resent to the new one at
     * once instead of after the 5 s timeout. Events older than the map are ignored, and so are
     * copies of a move the map already has. One takeover can move several partitions with the
     * same epoch, and every back-end node pushes its own copy of each event, so an event with
     * the map's epoch still counts when it names a partition the map has elsewhere.
     */
    void onPartitionMoved(Map<String, Object> data) {
        long epoch = ((Number) data.get("epoch")).longValue();
        String partition = String.valueOf(data.get("partition"));
        String newOwner = String.valueOf(data.get("node"));
        String oldOwner;
        synchronized (this) {   // same lock as refreshPartitionMap, so a refresh cannot undo the move
            PartitionMap m = map;
            if (m != null && (epoch < m.epoch()
                    || (epoch == m.epoch() && newOwner.equals(m.partitions().get(partition))))) {
                return;
            }
            oldOwner = m == null ? null : m.partitions().get(partition);
            if (m == null || m.coordinator().equals(oldOwner)) {
                map = null;   // the coordinator moved too: the next call fetches a full map
            } else {
                map = m.withOwner(epoch, partition, newOwner);
            }
            lastNewOwner = newOwner;
        }
        LOG.info(() -> "Partition " + partition + " moved to " + newOwner + " (epoch " + epoch + ")");
        inFlight.forEach((pid, target) -> {
            boolean wasOnOldOwner = oldOwner != null ? target.equals(oldOwner) : !target.equals(newOwner);
            if (wasOnOldOwner) {
                eventsMbox.send(pid, REROUTE);
            }
        });
    }

    private static OtpErlangBinary binary(String s) {
        return new OtpErlangBinary(s.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        closed = true;
        eventsMbox.close();
        historyMbox.close();
        node.close();
    }
}
