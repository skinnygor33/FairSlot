package it.unipi.dsmt.fairslot.web.db;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** booking_history as the Erlang back-end fills it: resends, any order, bad records. */
class HistoryDaoTest {

    static final long SLOT = 1_796_040_000_000L;

    Database db;
    HistoryDao history;

    @BeforeEach
    void setUp() {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";
        db = new Database(url, "sa", "");
        db.initSchema();
        UserDao users = new UserDao(db);
        users.create("alice", "Alice", "h", "student");
        users.create("bob", "Bob", "h", "student");
        history = new HistoryDao(db);
    }

    static Map<String, Object> rec(String booking, String user, String resource, long slot, String status) {
        return Map.of("booking_id", booking, "user", user, "resource_id", resource, "slot_start", slot,
                "status", status, "at", 0L);
    }

    @Test
    void oneRowPerBookingWithItsLatestStatus() throws Exception {
        history.record(List.of(rec("b-1@rooms-B1", "alice", "room:B1-101", SLOT, "booked")));
        history.record(List.of(rec("b-1@rooms-B1", "alice", "room:B1-101", SLOT, "checked_in")));
        assertEquals(List.of(new HistoryDao.Entry("b-1@rooms-B1", "room:B1-101", SLOT, "checked_in")),
                history.forUser("alice"));
    }

    @Test
    void resendsAndOutOfOrderRecordsDoNotGoBack() throws Exception {
        history.record(List.of(rec("b-2@equip-pool", "bob", "equip:proj-01", SLOT, "cancelled"),
                rec("b-2@equip-pool", "bob", "equip:proj-01", SLOT, "booked")));   // arrives after
        history.record(List.of(rec("b-2@equip-pool", "bob", "equip:proj-01", SLOT, "booked")));   // resent
        assertEquals(List.of(new HistoryDao.Entry("b-2@equip-pool", "equip:proj-01", SLOT, "cancelled")),
                history.forUser("bob"));
    }

    @Test
    void recordsThatCanNeverBeWrittenAreSkippedNotFatal() throws Exception {
        history.record(List.of(rec("b-3@rooms-B1", "ghost", "room:B1-101", SLOT, "booked"),      // no such user
                rec("b-4@rooms-B1", "alice", "room:Z9-999", SLOT, "booked"),                       // no such resource
                rec("b-5@rooms-B1", "alice", "room:B1-102", SLOT + 3_600_000L, "no_show")));
        assertEquals(List.of(new HistoryDao.Entry("b-5@rooms-B1", "room:B1-102", SLOT + 3_600_000L, "no_show")),
                history.forUser("alice"));
    }

    @Test
    void historyIsPerUserMostRecentSlotFirst() throws Exception {
        history.record(List.of(rec("b-6@rooms-B1", "alice", "room:B1-101", SLOT, "booked"),
                rec("b-7@rooms-B2", "alice", "room:B2-201", SLOT + 7_200_000L, "booked"),
                rec("b-8@rooms-B2", "bob", "room:B2-202", SLOT, "booked")));
        assertEquals(List.of("b-7@rooms-B2", "b-6@rooms-B1"),
                history.forUser("alice").stream().map(HistoryDao.Entry::bookingId).toList());
    }
}
