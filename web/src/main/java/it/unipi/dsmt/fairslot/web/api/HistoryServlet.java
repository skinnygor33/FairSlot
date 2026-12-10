package it.unipi.dsmt.fairslot.web.api;

import it.unipi.dsmt.fairslot.web.db.HistoryDao;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code GET /api/history -> {"bookings": [{"booking_id", "resource_id", "slot_start", "status"}]}}
 *
 * <p>The logged-in user's bookings as the Erlang back-end reported them (async, so a change
 * shows up about a second later). {@code status} is {@code booked}, {@code checked_in},
 * {@code cancelled} or {@code no_show}. Empty with the mock back-end.
 */
@WebServlet("/api/history")
public class HistoryServlet extends ApiServlet {

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        List<Map<String, Object>> bookings = app().history().forUser(user(req)).stream()
                .map(HistoryServlet::json).toList();
        writeJson(resp, 200, Map.of("bookings", bookings));
    }

    private static Map<String, Object> json(HistoryDao.Entry e) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("booking_id", e.bookingId());
        m.put("resource_id", e.resourceId());
        m.put("slot_start", e.slotStart());
        m.put("status", e.status());
        return m;
    }
}
