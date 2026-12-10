import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Demo 5 - node crash, primary-backup failover, coordinator election, and rerouting.
 *
 * <ol>
 *   <li>Create a confirmed booking and an active hold across partitions before failover.</li>
 *   <li>Kill a primary backend node (or pass a node PID/command) while the web tier stays up.</li>
 *   <li>Verify existing bookings and holds survive on the promoted backup node without data loss.</li>
 *   <li>Verify new single bookings and 2PC bundle bookings succeed after failover and coordinator election.</li>
 * </ol>
 *
 * <pre>
 * java demo/Demo5Failover.java [baseUrl] [room] [equipment] [date]
 * java demo/Demo5Failover.java http://localhost:8080 room:B1-101 equip:proj-01 2026-12-11
 * </pre>
 * Defaults: http://localhost:8080, room:B1-101, equip:proj-01, tomorrow. Exit code 0 = PASS.
 */
public class Demo5Failover {

    public static void main(String[] args) throws Exception {
        String base = args.length > 0 ? args[0] : "http://localhost:8080";
        String room = args.length > 1 ? args[1] : "room:B1-101";
        String equip = args.length > 2 ? args[2] : "equip:proj-01";
        String date = args.length > 3 ? args[3] : LocalDate.now().plusDays(7).toString();

        System.out.printf("Demo 5 - failover & recovery: %s + %s on %s, server %s%n%n", room, equip, date, base);

        Client observer = Client.login(base, "student49", "fairslot");
        List<Long> free = observer.freeInBoth(room, equip, date);
        if (free.size() < 4) {
            System.out.println("Need 4 free hours on that day: pick another date. FAIL");
            System.exit(2);
        }

        boolean pass = true;

        // 1. Pre-failover state: confirm one booking and create one hold.
        long s1 = free.get(0);
        long s2 = free.get(1);
        long s3 = free.get(2);
        long s4 = free.get(3);

        Client alice = Client.login(base, "student41", "fairslot");
        Client bob = Client.login(base, "student42", "fairslot");
        Client carol = Client.login(base, "student43", "fairslot");

        Client.Response hold1 = alice.post("/api/holds", "{\"resourceId\":\"" + room + "\",\"slotStart\":" + s1 + "}");
        Client.Response confirm1 = hold1.status == 201
                ? alice.post("/api/holds/" + hold1.field("hold_id") + "/confirm", "")
                : new Client.Response(0, "");
        Client.Response hold2 = bob.post("/api/holds", "{\"resourceId\":\"" + equip + "\",\"slotStart\":" + s2 + "}");

        boolean preOk = confirm1.status == 200
                && "booked".equals(observer.stateOf(room, date, s1))
                && hold2.status == 201
                && "held".equals(observer.stateOf(equip, date, s2));
        System.out.printf("1) Pre-failover booking (%s @ %s) and hold (%s @ %s): %s%n",
                room, Client.hour(s1), equip, Client.hour(s2), preOk ? "OK" : "WRONG");
        pass &= preOk;

        // 2. Prompt operator (or auto-kill if FAIRSLOT_KILL_CMD is set) to crash a primary node.
        String killCmd = System.getenv("FAIRSLOT_KILL_CMD");
        if (killCmd != null && !killCmd.isBlank()) {
            System.out.printf("2) Executing failover trigger: %s%n", killCmd);
            new ProcessBuilder("bash", "-c", killCmd).inheritIO().start().waitFor();
        } else {
            System.out.println("2) Kill one backend node now (e.g. Ctrl+C on fairslot_a or fairslot_b), then press Enter...");
            System.in.read();
        }
        Thread.sleep(1500);

        // 3. Verify pre-failover booking and hold survived on the promoted backup.
        String roomS1After = observer.stateOf(room, date, s1);
        String equipS2After = observer.stateOf(equip, date, s2);
        boolean stateSurvived = "booked".equals(roomS1After) && "held".equals(equipS2After);
        System.out.printf("3) Post-failover state preserved (room=%s, equip=%s): %s%n",
                roomS1After, equipS2After, stateSurvived ? "OK" : "WRONG");
        pass &= stateSurvived;

        // 4. Confirm the surviving hold and execute a new 2PC bundle booking post-failover.
        Client.Response confirm2 = bob.post("/api/holds/" + hold2.field("hold_id") + "/confirm", "");
        String bundleJson = "{\"items\":[{\"resourceId\":\"" + room + "\",\"slotStart\":" + s3 + "},"
                + "{\"resourceId\":\"" + equip + "\",\"slotStart\":" + s3 + "}]}";
        Client.Response bundleOk = carol.post("/api/bookings/bundle", bundleJson);

        boolean postOpsOk = confirm2.status == 200
                && "booked".equals(observer.stateOf(equip, date, s2))
                && bundleOk.status == 201
                && "booked".equals(observer.stateOf(room, date, s3))
                && "booked".equals(observer.stateOf(equip, date, s3));
        System.out.printf("4) Post-failover confirm (HTTP %d) & 2PC bundle booking (HTTP %d): %s%n",
                confirm2.status, bundleOk.status, postOpsOk ? "OK" : "WRONG");
        pass &= postOpsOk;

        // Cleanup temporary test reservations if needed
        System.out.printf("%nDemo 5 result: %s (slot %s left free for next run)%n",
                pass ? "PASS" : "FAIL", Client.hour(s4));
        System.exit(pass ? 0 : 1);
    }

    static class Client {
        final String base;
        final String user;
        final HttpClient http;

        Client(String base, String user, HttpClient http) {
            this.base = base;
            this.user = user;
            this.http = http;
        }

        static Client login(String base, String user, String pass) throws Exception {
            HttpClient http = HttpClient.newBuilder()
                    .cookieHandler(new CookieManager())
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();
            Client c = new Client(base, user, http);
            Response r = c.post("/api/auth/login", "{\"username\":\"" + user + "\",\"password\":\"" + pass + "\"}");
            if (r.status != 200) {
                throw new IllegalStateException("Login failed for " + user + ": HTTP " + r.status + " " + r.body);
            }
            return c;
        }

        Response post(String path, String json) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json))
                    .build();
            HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
            return new Response(r.statusCode(), r.body());
        }

        Response get(String path) throws Exception {
            HttpRequest req = HttpRequest.newBuilder(URI.create(base + path)).build();
            HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
            return new Response(r.statusCode(), r.body());
        }

        List<Long> freeInBoth(String a, String b, String date) throws Exception {
            List<Long> inA = freeSlots(a, date);
            List<Long> out = new ArrayList<>();
            for (Long s : freeSlots(b, date)) {
                if (inA.contains(s)) out.add(s);
            }
            return out;
        }

        private List<Long> freeSlots(String resource, String date) throws Exception {
            Matcher m = Pattern.compile("\\{\"start\":(\\d+),\"state\":\"free\"")
                    .matcher(get("/api/resources/" + resource + "/availability?date=" + date).body);
            List<Long> out = new ArrayList<>();
            while (m.find()) out.add(Long.parseLong(m.group(1)));
            return out;
        }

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
                Matcher m = Pattern.compile("\"" + name + "\":\"?([^\",}]+)").matcher(body);
                return m.find() ? m.group(1) : null;
            }
        }
    }
}
