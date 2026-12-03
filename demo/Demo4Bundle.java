import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Demo 4 — Bundle booking (proposal §6).
 * A group room and a projector, owned by different back-end nodes, are booked together
 * through two-phase commit. Three steps:
 * <ol>
 *   <li>a bundle of two free resources commits: both are booked by the same student;</li>
 *   <li>a bundle where the projector is already held aborts: the room is not booked either
 *       and no quota is spent;</li>
 *   <li>several students send the same bundle at once: exactly one gets both resources and
 *       nobody ends up with only half of the bundle.</li>
 * </ol>
 *
 * <pre>
 * java demo/Demo4Bundle.java [baseUrl] [room] [equipment] [date] [racers]
 * java demo/Demo4Bundle.java http://localhost:8080 room:B2-201 equip:proj-01 2026-12-04 10
 * </pre>
 * Defaults: http://localhost:8080, room:B2-201, equip:proj-01, tomorrow, 10 racers. Exit code 0 = PASS.
 */
public class Demo4Bundle {

    public static void main(String[] args) throws Exception {
        String base = args.length > 0 ? args[0] : "http://localhost:8080";
        String room = args.length > 1 ? args[1] : "room:B2-201";
        String equip = args.length > 2 ? args[2] : "equip:proj-01";
        String date = args.length > 3 ? args[3] : LocalDate.now().plusDays(1).toString();
        int racers = args.length > 4 ? Integer.parseInt(args[4]) : 10;

        System.out.printf("Demo 4 - bundle booking: %s + %s on %s, server %s%n%n", room, equip, date, base);

        Client observer = Client.login(base, "student49", "fairslot");
        List<Long> free = observer.freeInBoth(room, equip, date);
        if (free.size() < 3) {
            System.out.println("Need 3 hours where both resources are free on that day: pick another date. FAIL");
            System.exit(2);
        }
        boolean pass = true;

        // 1. Commit on both nodes.
        long s1 = free.get(0);
        Client alice = Client.login(base, "student44", "fairslot");
        System.out.printf("1) %s books %s + %s at %s%n", alice.user, room, equip, Client.hour(s1));
        Client.Response ok = alice.post("/api/bookings/bundle", bundle(room, equip, s1));
        System.out.printf("   HTTP %d %s%n", ok.status, ok.body);
        boolean both = "booked".equals(observer.stateOf(room, date, s1)) && "booked".equals(observer.stateOf(equip, date, s1));
        System.out.printf("   both now booked (seen by %s): %s%n%n", observer.user, both ? "OK" : "WRONG");
        pass &= ok.status == 201 && both;

        // 2. One part is taken: nothing is booked.
        long s2 = free.get(1);
        Client bob = Client.login(base, "student45", "fairslot");
        Client carol = Client.login(base, "student46", "fairslot");
        Client.Response held = bob.post("/api/holds", "{\"resourceId\":\"" + equip + "\",\"slotStart\":" + s2 + "}");
        System.out.printf("2) %s holds %s at %s (HTTP %d)%n", bob.user, equip, Client.hour(s2), held.status);
        String quotaBefore = carol.get("/api/quota").field("used_hours");
        Client.Response refused = carol.post("/api/bookings/bundle", bundle(room, equip, s2));
        System.out.printf("   %s asks for %s + %s at the same hour: HTTP %d %s%n", carol.user, room, equip, refused.status, refused.body);
        String roomState = observer.stateOf(room, date, s2);
        String quotaAfter = carol.get("/api/quota").field("used_hours");
        System.out.printf("   %s is still %s: %s%n", room, roomState, "free".equals(roomState) ? "OK (not half-booked)" : "WRONG");
        System.out.printf("   %s's quota %s -> %s hours: %s%n%n", carol.user, quotaBefore, quotaAfter,
                quotaBefore != null && quotaBefore.equals(quotaAfter) ? "OK" : "WRONG");
        pass &= held.status == 201 && refused.status == 409 && "free".equals(roomState)
                && quotaBefore != null && quotaBefore.equals(quotaAfter);
        bob.post("/api/holds/" + held.field("hold_id") + "/release", "");

        // 3. Many identical bundles at once.
        long s3 = free.get(2);
        List<Client> students = new ArrayList<>();
        for (int i = 1; i <= racers; i++) {
            students.add(Client.login(base, String.format("student%02d", 30 + i), "fairslot"));
        }
        System.out.printf("3) %d students send the same bundle for %s at the same instant%n", racers, Client.hour(s3));
        ExecutorService pool = Executors.newFixedThreadPool(racers);
        CountDownLatch go = new CountDownLatch(1);
        Map<String, Client.Response> results = new ConcurrentHashMap<>();
        List<Future<?>> futures = new ArrayList<>();
        for (Client s : students) {
            futures.add(pool.submit(() -> {
                go.await();
                results.put(s.user, s.post("/api/bookings/bundle", bundle(room, equip, s3)));
                return null;
            }));
        }
        long t0 = System.nanoTime();
        go.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        pool.shutdown();

        Map<String, Integer> outcomes = new TreeMap<>();
        List<Client> winners = new ArrayList<>();
        for (Client s : students) {
            Client.Response r = results.get(s.user);
            outcomes.merge(r.status == 201 ? "bundle booked" : r.field("error"), 1, Integer::sum);
            if (r.status == 201) {
                winners.add(s);
            }
        }
        System.out.printf("   answered in %d ms:%n", ms);
        outcomes.forEach((k, v) -> System.out.printf("     %-14s %3d%n", k, v));
        boolean oneWinner = winners.size() == 1;
        pass &= oneWinner;
        if (oneWinner) {
            Client w = winners.get(0);
            boolean whole = "mine".equals(w.stateOf(room, date, s3)) && "mine".equals(w.stateOf(equip, date, s3));
            System.out.printf("   %s has both resources: %s%n", w.user, whole ? "OK" : "WRONG");
            pass &= whole;
        }
        // Nobody else holds or booked either part on their own.
        for (Client s : students) {
            if (!winners.contains(s) && ("mine".equals(s.stateOf(room, date, s3)) || "mine".equals(s.stateOf(equip, date, s3)))) {
                System.out.printf("   %s ended up with half of the bundle: WRONG%n", s.user);
                pass = false;
            }
        }

        System.out.println();
        System.out.println(pass ? "PASS: bundles are all-or-nothing, also under contention." : "FAIL");
        System.exit(pass ? 0 : 1);
    }

    static String bundle(String room, String equip, long slot) {
        return "{\"items\":[{\"resourceId\":\"" + room + "\",\"slotStart\":" + slot + "},"
                + "{\"resourceId\":\"" + equip + "\",\"slotStart\":" + slot + "}]}";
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

        /** Slot starts of the day that are free in both resources, in order. */
        List<Long> freeInBoth(String a, String b, String date) throws Exception {
            List<Long> inA = freeSlots(a, date);
            List<Long> out = new ArrayList<>();
            for (Long s : freeSlots(b, date)) {
                if (inA.contains(s)) {
                    out.add(s);
                }
            }
            return out;
        }

        private List<Long> freeSlots(String resource, String date) throws Exception {
            Matcher m = Pattern.compile("\\{\"start\":(\\d+),\"state\":\"free\"")
                    .matcher(get("/api/resources/" + resource + "/availability?date=" + date).body);
            List<Long> out = new ArrayList<>();
            while (m.find()) {
                out.add(Long.parseLong(m.group(1)));
            }
            return out;
        }

        /** free / held / booked / mine, as this user sees the slot. */
        String stateOf(String resource, String date, long slot) throws Exception {
            Matcher m = Pattern.compile("\\{\"start\":" + slot + ",\"state\":\"(\\w+)\"")
                    .matcher(get("/api/resources/" + resource + "/availability?date=" + date).body);
            return m.find() ? m.group(1) : null;
        }

        static String hour(long ms) {
            return Instant.ofEpochMilli(ms).atZone(java.time.ZoneId.systemDefault()).toLocalDateTime().toString();
        }

        record Response(int status, String body) {
            String field(String name) {
                Matcher m = Pattern.compile("\"" + name + "\":\"?([^\",}]*)").matcher(body);
                return m.find() ? m.group(1) : null;
            }
        }
    }
}
