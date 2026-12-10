package it.unipi.dsmt.fairslot.web.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * The {@code booking_history} table: a copy of the Erlang back-end's bookings, written
 * asynchronously (proposal §3, week 4). The back-end queues a record for every status change
 * and resends it until this side acks, so {@link #record} must be idempotent: a booking has one
 * row, and a status only replaces one that comes earlier in its life
 * ({@code booked < checked_in < cancelled | no_show}), whatever order the records arrive in.
 */
public class HistoryDao {

    private static final Logger LOG = Logger.getLogger(HistoryDao.class.getName());

    /** One row of a user's history. */
    public record Entry(String bookingId, String resourceId, long slotStart, String status) { }

    private final Database db;

    public HistoryDao(Database db) {
        this.db = db;
    }

    /**
     * Writes one batch from the back-end. Records that can never be written (unknown user or
     * resource) are logged and skipped, so they are acked and not resent forever; any other
     * SQL error is thrown, so the batch is not acked and the back-end resends it.
     */
    public void record(List<Map<String, Object>> records) throws SQLException {
        try (Connection c = db.open()) {
            for (Map<String, Object> r : records) {
                write(c, String.valueOf(r.get("booking_id")), String.valueOf(r.get("user")),
                        String.valueOf(r.get("resource_id")), ((Number) r.get("slot_start")).longValue(),
                        String.valueOf(r.get("status")));
            }
        }
    }

    private void write(Connection c, String bookingId, String user, String resourceId, long slotStart,
                       String status) throws SQLException {
        String current = statusOf(c, bookingId);
        if (current == null) {
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO booking_history (booking_id, username, resource_id, slot_start, status) "
                            + "VALUES (?, ?, ?, ?, ?)")) {
                ps.setString(1, bookingId);
                ps.setString(2, user);
                ps.setString(3, resourceId);
                ps.setLong(4, slotStart);
                ps.setString(5, status);
                ps.executeUpdate();
                return;
            } catch (SQLException e) {
                if (!isConstraintViolation(e)) {
                    throw e;
                }
                current = statusOf(c, bookingId);   // inserted meanwhile by another web node?
                if (current == null) {
                    LOG.warning(() -> "Skipping history of " + bookingId + " (" + user + ", " + resourceId
                            + "): " + e.getMessage());
                    return;
                }
            }
        }
        if (rank(status) > rank(current)) {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE booking_history SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE booking_id = ?")) {
                ps.setString(1, status);
                ps.setString(2, bookingId);
                ps.executeUpdate();
            }
        }
    }

    /** The user's bookings, most recent slot first. */
    public List<Entry> forUser(String user) {
        String sql = "SELECT booking_id, resource_id, slot_start, status FROM booking_history "
                + "WHERE username = ? ORDER BY slot_start DESC, booking_id";
        try (Connection c = db.open(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, user);
            try (ResultSet rs = ps.executeQuery()) {
                List<Entry> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(new Entry(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4)));
                }
                return out;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the history of " + user, e);
        }
    }

    private static String statusOf(Connection c, String bookingId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT status FROM booking_history WHERE booking_id = ?")) {
            ps.setString(1, bookingId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    static int rank(String status) {
        switch (status) {
            case "booked":
                return 0;
            case "checked_in":
                return 1;
            default:   // cancelled, no_show: final
                return 2;
        }
    }

    private static boolean isConstraintViolation(SQLException e) {
        return e.getSQLState() != null && e.getSQLState().startsWith("23");
    }
}
