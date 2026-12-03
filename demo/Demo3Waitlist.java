import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Demo 3 — Waitlist and no-show (proposal §6).
 * A booking is cancelled (or its check-in is missed) and the first student on the waitlist
 * receives a live offer over WebSocket, exactly as the browser would. They decline it, so the
 * offer passes to the second student, who accepts and gets the booking.
 *
 * <pre>
 * java demo/Demo3Waitlist.java [baseUrl] [resourceId] [date]            cancel: runs in seconds
 * java demo/Demo3Waitlist.java [baseUrl] [resourceId] --no-show         missed check-in: ~16 min
 * </pre>
 * Defaults: http://localhost:8080, room:B1-102, tomorrow. With --no-show the slot is the
 * current hour, so the booker's check-in deadline passes while the script waits.
 * Exit code 0 = PASS.
 */
public class Demo3Waitlist {

    static final long CANCEL_WAIT_MS = 5_000;
    static final long NO_SHOW_WAIT_MS = 17 * 60_000;   // 15 min check-in window + timers + margin

    public static void main(String[] args) throws Exception {
        List<String> plain = new ArrayList<>();
        boolean noShow = false;
        for (String a : args) {
            if (a.equals("--no-show")) {
                noShow = true;
            } else {
                plain.add(a);
            }
        }
        String base = plain.size() > 0 ? plain.get(0) : "http://localhost:8080";
        String resource = plain.size() > 1 ? plain.get(1) : "room:B1-102";
        String date = plain.size() > 2 ? plain.get(2) : LocalDate.now().plusDays(1).toString();

        System.out.printf("Demo 3 - waitlist and %s on %s, server %s%n%n", noShow ? "no-show" : "cancellation", resource, base);

        Client booker = Client.login(base, "student41", "fairslot");
        Client first = Client.login(base, "student42", "fairslot");
        Client second = Client.login(base, "student43", "fairslot");

        long slot;
        if (noShow) {
            slot = Instant.now().truncatedTo(ChronoUnit.HOURS).toEpochMilli();   // the hour that is running now
        } else {
            Long free = booker.firstFreeSlot(resource, date);
            if (free == null) {
                System.out.println("No free slot left on that day: pick another date. FAIL");
                System.exit(2);
            }
            slot = free;
        }
        System.out.printf("Slot: %s at %s%n", resource, Client.hour(slot));

        // The two waiting students have the page open: a live WebSocket each.
        Live firstLive = first.openLive();
        Live secondLive = second.openLive();

        Client.Response hold = booker.post("/api/holds", json(resource, slot));
        if (hold.status != 201) {
            System.out.println("Could not hold the slot: " + hold.body + "  FAIL");
            System.exit(2);
        }
        String bookingId = booker.post("/api/holds/" + hold.field("hold_id") + "/confirm", "").field("booking_id");
        System.out.printf("%s booked it: %s%n", booker.user, bookingId);

        String p1 = first.post("/api/waitlist", json(resource, slot)).field("position");
        String p2 = second.post("/api/waitlist", json(resource, slot)).field("position");
        System.out.printf("%s joins the waitlist: position %s%n", first.user, p1);
        System.out.printf("%s joins the waitlist: position %s%n%n", second.user, p2);
        boolean pass = "1".equals(p1) && "2".equals(p2);

        long t0 = System.currentTimeMillis();
        long wait;
        if (noShow) {
            System.out.printf("%s does not check in. Waiting for the check-in deadline (up to %d min)...%n",
                    booker.user, NO_SHOW_WAIT_MS / 60_000);
            wait = NO_SHOW_WAIT_MS;
        } else {
            Client.Response cancel = booker.post("/api/bookings/" + bookingId + "/cancel", "");
            System.out.printf("%s cancels: HTTP %d%n", booker.user, cancel.status);
            pass &= cancel.status == 200;
            wait = CANCEL_WAIT_MS;
        }

        String offer1 = firstLive.awaitOffer(resource, slot, wait);
        if (offer1 == null) {
            System.out.printf("No offer reached %s within %d s.  FAIL%n", first.user, wait / 1000);
            System.exit(1);
        }
        System.out.printf("LIVE  %s receives an offer after %d ms: %s%n", first.user, System.currentTimeMillis() - t0, offer1);
        boolean secondEarly = secondLive.awaitOffer(resource, slot, 300) != null;
        System.out.printf("      %s (position 2) received nothing yet: %s%n", second.user, secondEarly ? "WRONG" : "OK");
        pass &= !secondEarly;

        String offerId1 = field(offer1, "offer_id");
        Client.Response decline = first.post("/api/offers/" + offerId1 + "/decline", "");
        System.out.printf("%n%s declines the offer: HTTP %d%n", first.user, decline.status);
        pass &= decline.status == 200;

        long t1 = System.currentTimeMillis();
        String offer2 = secondLive.awaitOffer(resource, slot, CANCEL_WAIT_MS);
        if (offer2 == null) {
            System.out.printf("The offer did not pass to %s.  FAIL%n", second.user);
            System.exit(1);
        }
        System.out.printf("LIVE  %s receives the offer after %d ms: %s%n", second.user, System.currentTimeMillis() - t1, offer2);

        Client.Response accept = second.post("/api/offers/" + field(offer2, "offer_id") + "/accept", "");
        System.out.printf("%s accepts: %s%n", second.user, accept.status == 200 ? "booked " + accept.field("booking_id") : accept.body);
        pass &= accept.status == 200;

        firstLive.close();
        secondLive.close();
        System.out.println();
        System.out.println(pass ? "PASS: the freed slot went down the waitlist in order, with live offers." : "FAIL");
        System.exit(pass ? 0 : 1);
    }

    static String json(String resource, long slot) {
        return "{\"resourceId\":\"" + resource + "\",\"slotStart\":" + slot + "}";
    }

    static String field(String json, String name) {
        Matcher m = Pattern.compile("\"" + name + "\":\"?([^\",}]*)").matcher(json);
        return m.find() ? m.group(1) : null;
    }

    /** One open WebSocket of a logged-in student: the notifications their browser tab would get. */
    static final class Live implements WebSocket.Listener {
        final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
        private final StringBuilder partial = new StringBuilder();
        private final ScheduledExecutorService keepAlive = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ws-ping");
            t.setDaemon(true);
            return t;
        });
        WebSocket socket;

        @Override
        public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                messages.add(partial.toString());
                partial.setLength(0);
            }
            ws.request(1);
            return null;
        }

        void started(WebSocket ws, String user) throws InterruptedException {
            socket = ws;
            String hello = messages.poll(5, TimeUnit.SECONDS);
            if (hello == null || !hello.contains("\"hello\"")) {
                throw new IllegalStateException("WebSocket for " + user + " not accepted: " + hello);
            }
            // Like the UI: a ping every 30 s keeps proxies from closing an idle socket.
            keepAlive.scheduleAtFixedRate(() -> socket.sendText("ping", true), 30, 30, TimeUnit.SECONDS);
        }

        /** The next offer for this slot, or null if none arrives in time; other messages are skipped. */
        String awaitOffer(String resource, long slot, long timeoutMs) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeoutMs;
            long left;
            while ((left = deadline - System.currentTimeMillis()) > 0) {
                String m = messages.poll(left, TimeUnit.MILLISECONDS);
                if (m != null && "offer".equals(field(m, "type")) && resource.equals(field(m, "resource_id"))
                        && String.valueOf(slot).equals(field(m, "slot_start"))) {
                    return m;
                }
            }
            return null;
        }

        void close() {
            keepAlive.shutdownNow();
            socket.sendClose(WebSocket.NORMAL_CLOSURE, "demo over");
        }
    }

    /** Minimal JSON-over-HTTP client with its own cookie jar (= its own login session). */
    static final class Client {
        final String base;
        final String user;
        final HttpClient http = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();

        Client(String base, String user) {
            this.base = base;
            this.user = user;
        }

        static Client login(String base, String user, String password) throws Exception {
            Client c = new Client(base, user);
            Response r = c.post("/api/auth/login", "{\"username\":\"" + user + "\",\"password\":\"" + password + "\"}");
            if (r.status != 200) {
                throw new IllegalStateException("Login failed for " + user + ": " + r.body);
            }
            return c;
        }

        /** Opens /ws with this client's session cookie, as the logged-in page does. */
        Live openLive() throws Exception {
            Live live = new Live();
            WebSocket ws = http.newWebSocketBuilder()
                    .buildAsync(URI.create(base.replaceFirst("^http", "ws") + "/ws"), live).join();
            live.started(ws, user);
            return live;
        }

        Response post(String path, String json) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json)).build();
            HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
            return new Response(r.statusCode(), r.body());
        }

        Response get(String path) throws Exception {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(base + path)).build(),
                    HttpResponse.BodyHandlers.ofString());
            return new Response(r.statusCode(), r.body());
        }

        Long firstFreeSlot(String resource, String date) throws Exception {
            Response r = get("/api/resources/" + resource + "/availability?date=" + date);
            Matcher m = Pattern.compile("\\{\"start\":(\\d+),\"state\":\"free\"").matcher(r.body);
            return m.find() ? Long.parseLong(m.group(1)) : null;
        }

        static String hour(long ms) {
            return Instant.ofEpochMilli(ms).atZone(java.time.ZoneId.systemDefault()).toLocalDateTime().toString();
        }

        record Response(int status, String body) {
            String field(String name) {
                return Demo3Waitlist.field(body, name);
            }
        }
    }
}
