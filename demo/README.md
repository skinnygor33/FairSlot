# Demo scripts

The five scenarios of the final demonstration (proposal §6). Each one is a single Java
file that talks to the REST API like real browsers would, prints what happened and ends
with **PASS** (exit code 0) or **FAIL** (exit code 1). Only a JDK 17+ is needed:

```sh
java demo/Demo1Contention.java [baseUrl] [clients] [resourceId] [date]
java demo/Demo2Quota.java [baseUrl] [user] [sessions] [requestsPerSession] [date] [--keep]
java demo/Demo3Waitlist.java [baseUrl] [resourceId] [date]          # cancellation, seconds
java demo/Demo3Waitlist.java [baseUrl] [resourceId] --no-show       # missed check-in, ~16 min
java demo/Demo4Bundle.java [baseUrl] [room] [equipment] [date] [racers]
java demo/Demo5Failover.java [baseUrl] [room] [equipment] [date]    # see deploy/README.md
```

| # | Scenario | Script | Status |
|---|---|---|---|
| 1 | Contention: many students, one slot | `Demo1Contention.java` | ready |
| 2 | Quota: one student, many sessions | `Demo2Quota.java` | ready |
| 3 | Waitlist and no-show: live offer in the browser | `Demo3Waitlist.java` | ready |
| 4 | Bundle booking: room + projector on two nodes | `Demo4Bundle.java` | ready |
| 5 | Failure: kill a node, including the coordinator | `Demo5Failover.java` (Ahmad), through `deploy/run-cluster.sh demo5` and `demo5-isolate` | ready |

Defaults target `http://localhost:8080` and tomorrow's date, using the demo accounts
(`student01`..`student50`, password `fairslot`). On the cloud VMs, pass the web VM's URL
as the first argument. Accounts used: demo 1 `student01`–`30`, demo 2 `student50`,
demo 3 `student41`–`43`, demo 4 `student31`–`40` and `student44`–`49`.

**Demo 3** listens on `/ws` with each waiting student's session, like their open browser
tab, so it checks the offer is *pushed*, not polled. In the presentation, also open the
UI as `student42` to show the offer popping up. `--no-show` books the hour that is running
now and waits for the booker's check-in deadline; start it ~15 min before showing it.

**Demo 4** exercises 2PC across nodes only if the room and the equipment are owned by
different nodes. The proposal (§3) partitions rooms by building and the equipment pool
separately; check the real partition map before the demo and pass another room if needed.
On the mock back-end the same script checks the API behaviour.

Example run against the dev server (mock back-end), 23 Nov 2026:

```
Demo 1 - contention: 30 students, room:B1-101 on 2026-11-24
30 simultaneous requests answered in 10 ms:
  hold granted     1
  slot_taken      29
Winner student01 confirms: booked b-9
29 students joined the waitlist, positions 1..29: OK
PASS: exactly one booking, everyone else on the waitlist.

Demo 2 - quota: student50 from 3 sessions x 6 requests on 2026-11-24
Quota before: 0/10 hours
Results of 18 simultaneous requests:
  hold granted     10
  quota_exceeded    8
Quota after: 10/10 hours
PASS: the weekly quota was never exceeded.
```

**Against the real back-end** (8 Dec 2026): demos 1–4 all PASS against Macarena's three
Erlang nodes (branch `macarena`, all on one PC), with the web tier started as
`FAIRSLOT_BACKEND=jinterface FAIRSLOT_ERLANG_NODES=fairslot_a@localhost,fairslot_b@localhost,fairslot_c@localhost FAIRSLOT_WEB_NODE=fairslot_web@localhost`.
The IDs then look like `b-2@rooms-B1`, and demo 4's bundle commits on two nodes
(`b-1@rooms-B2` on `fairslot_b`, `b-1@equip-pool` on `fairslot_c`). After killing `fairslot_c`,
the web tier moved `equip-pool` and `quota-2` to `fairslot_a` on the `partition_moved` events,
and the next hold on the projector was answered in 35 ms.

**Demo 5** (10 Dec 2026, Ahmad's back-end with coordinator election): PASS killing
`fairslot_a`, the coordinator. The web tier got `partition_moved` for `rooms-B1` and `quota-0`,
fetched the new map from `fairslot_b` (the new coordinator), and the bundle after the crash
committed. With the default resources (`room:B2-201`, `equip:proj-01`) nothing booked lives on
`fairslot_a`, so pass `room:B1-101` to show a booking surviving on the promoted backup:
`java demo/Demo5Failover.java http://localhost:8080 room:B1-101 equip:proj-01`.

**All five again** (13 Dec 2026, `deploy/run-cluster.sh`, back-end v0.3): PASS, with demo 5 both
crashing `fairslot_a` (`demo5`) and cutting it off from the other two (`demo5-isolate`). In
both, `fairslot_a` then comes back, receives the state and gets its partitions again. Demo 4
is now also reliable under contention: before, the 10 racing bundles could all be refused.

Demos 3 and 4 against the dev server (mock back-end), 3 Dec 2026:

```
Demo 3 - waitlist and cancellation on room:B1-102
student41 booked it: b-2
student42 joins the waitlist: position 1
student43 joins the waitlist: position 2
student41 cancels: HTTP 200
LIVE  student42 receives an offer after 18 ms: {"type":"offer",...,"offer_id":"o-3",...}
      student43 (position 2) received nothing yet: OK
student42 declines the offer: HTTP 200
LIVE  student43 receives the offer after 0 ms: {"type":"offer",...,"offer_id":"o-4",...}
student43 accepts: booked b-5
PASS: the freed slot went down the waitlist in order, with live offers.

Demo 4 - bundle booking: room:B2-201 + equip:proj-01 on 2026-12-04
1) student44 books room:B2-201 + equip:proj-01 at 2026-12-04T08:00
   HTTP 201 {"booking_ids":["b-6","b-7"],"bundle_id":"x-8"}
   both now booked (seen by student49): OK
2) student45 holds equip:proj-01 at 2026-12-04T09:00 (HTTP 201)
   student46 asks for room:B2-201 + equip:proj-01 at the same hour: HTTP 409 {"error":"slot_taken",...}
   room:B2-201 is still free: OK (not half-booked)
   student46's quota 0 -> 0 hours: OK
3) 10 students send the same bundle for 2026-12-04T10:00 at the same instant
     bundle booked    1
     slot_taken       9
   student32 has both resources: OK
PASS: bundles are all-or-nothing, also under contention.
```
