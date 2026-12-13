# Erlang back-end: design notes

> **Status: v0.3, 13 Dec 2026.** v0.2 added §6b (booking history). v0.3 rewrites replication
> (§4) and failover (§5), and adds the no-show penalty and the clock-skew tolerance (§3).
> It changes Ahmad's `fairslot_failover` and Roger's coordinator and decision log: for review
> by both.
> The web tier still codes only against [message-contract.md](message-contract.md); §7 lists
> what this back-end adds to it.

## 1. Processes on a node

| Process | Module | What it does |
|---|---|---|
| `fairslot_gateway` | `fairslot_gateway` | Entry point for the web tier and for 2PC. Routes, never executes. |
| `fairslot_p_<partition>` | `fairslot_partition` | One per partition the node is primary **or backup** of. |
| `fairslot_map` | `fairslot_map` | This node's copy of the partition map (ETS for reads). |
| `fairslot_failover` | `fairslot_failover` | Failure detection, election, partition layout, rejoin (§5). |
| `fairslot_decision_log` | `fairslot_decision_log` | On every node: the 2PC coordinator's log and its replicas. |
| `fairslot_coordinator` | `fairslot_coordinator` | Only on the coordinator node. |
| `fairslot_role_sup` | `fairslot_role_sup` | Supervises the partitions and the coordinator, which come and go with the map. |

The booking rules are pure functions: `fairslot_resources` (holds, bookings, waitlist,
check-in, 2PC participant) and `fairslot_quota` (weekly counter). They change state only
through `fairslot_store`, which records every write. That is what gets replicated.

**One process per partition, not per resource.** The proposal (§3) says one process per
resource. We deviate on purpose: a bundle's items in one partition are prepared atomically,
there is one ordered replication stream per partition, and the unit that fails over is the
process itself. Requests for one slot are still serialized, which is what the proposal needs
the process for. The cost is that two resources of the same building share a process. (To be
mentioned in the report.)

## 2. Partitions and routing

- Rooms are partitioned by building (`rooms-B1`, `rooms-B2`, …), the equipment pool is
  `equip-pool`, and users are hashed over quota shards `quota-0 … quota-N-1`
  (N = number of nodes).
- Initial layout with nodes `[a, b, c]`: `rooms-B1` a/b, `rooms-B2` b/c, `equip-pool` c/a,
  `quota-0` a/b, `quota-1` b/c, `quota-2` c/a (primary/backup). Coordinator: `a`. Each node is
  backup of exactly one other node's partitions, so one crash means one node takes over.
  The room and the projector of demo 4 (`room:B2-201`, `equip:proj-01`) are on different
  nodes.
- **IDs name their partition:** `h-17@rooms-B1`, `b-3@equip-pool`, `o-5@rooms-B2`. The web tier
  sends confirm / cancel / check-in / offers to the coordinator (they carry no resource), and
  the gateway forwards them to the owner by the part after `@`. The web tier must treat IDs
  as opaque.
- The gateway forwards any request whose partition is primary elsewhere (at most 2 hops), and
  answers `{wrong_owner, Epoch}` only when it cannot. `{quota}` goes to the user's shard and
  `{book_bundle, …}` to the coordinator, from any node.
- Fencing: a partition answers `stale_epoch` when a request's epoch is older than the epoch
  at which the partition got its current primary.

## 3. Policies

| Policy | Rule |
|---|---|
| Hold | 5 min, `hold_expiring` 1 min before, then `hold_expired` and the hour back. |
| Quota-then-slot | On `hold` and `accept_offer` the partition checks the slot locally, then reserves 1 h on the user's quota shard, then places the hold. Partitions are serial, so nobody can take the slot in between. |
| Quota counter | 10 h per user per week. A reservation counts in the week it is **made** (Monday 00:00 UTC), the same week `{quota}` reports. Reservations are keyed by request ID (holds, offers) or transaction ID (bundles), so a resend after a failover never counts twice. Hours come back one per slot (token = the slot), so a repeated refund is ignored. |
| Refunds | Release, hold expiry, and cancel before the start give the hour back. A no-show and a cancel after the start do not. Pending refunds sit in a replicated table and are resent until the shard confirms. |
| No-show penalty | The first no-show in 4 weeks is free. Each further one lowers the weekly limit by 2 h, down to 2 h. The partition sends the strike to the user's shard like a refund (replicated, resent until confirmed, counted once per booking). `{quota}` reports `no_shows` and the reduced `limit_hours`. |
| Clock skew | Every deadline check tolerates `clock_skew_ms` (1 s): a user is never late because the new primary's clock runs ahead of the old one's. The coordinator compares the clocks and logs a warning beyond that. |
| Waitlist | Only on a taken slot (`slot_free` otherwise). A freed slot goes to the first user as a 10-min offer. Decline and expiry pass it on. With nobody left, `slot_freed`. |
| Check-in | Opens 15 min before the start and closes 15 min after it (or 15 min after booking, for a slot that already started). A missed check-in means `checkin_missed`, and the slot goes to the waitlist while part of the hour is left (contract v0.3). |
| Duplicates | Every non-read result, errors included, is stored under its request ID and replayed on a resend. Transient errors (`unavailable`, `stale_epoch`) are not stored, so the resend runs again. |

Defaults are in `fairslot_config` and can be overridden through the app environment
(the tests shorten every timer that way).

## 4. Replication (primary-backup)

```erlang
%% primary -> {fairslot_p_<Partition>, Node}, gen_server:call
{repl, Epoch, Seq, Writes}        %% Writes :: [{put, Table, Key, Value} | {del, Table, Key}]
    -> ok | {error, need_snapshot | stale_epoch | not_backup}
{snapshot, Epoch, Seq, Tables}    %% whole state, when the node is behind or new
    -> ok | {error, stale_epoch | not_backup}
get_snapshot                      %% a primary that starts empty looks for a copy first
    -> {Role, Loaded, Seq, Tables}
```

- `Seq` counts write batches. A backup applies batch `Seq` only after `Seq-1`. Otherwise it
  answers `need_snapshot` and gets the whole state.
- **No ack from the backup, no reply to the user** (proposal §4). The writes include the slot,
  the stored result under the request ID, quota reservations, pending refunds and strikes, and
  every deadline. If the backup does not ack within `repl_timeout` (1.5 s), the primary drops
  the write and answers `unavailable`; the web tier resends with the same request ID. The
  primary never goes on alone: if it did, a node cut off from the others would keep confirming
  bookings that its backup, promoted meanwhile, knows nothing about.
- While it waits, the primary re-reads the map before every try, so a replacement backup named
  in the meantime is used at once and a deposed primary gives up.
- A refused write may still have reached the backup. If that backup is then promoted, the
  resent request finds the stored result, so the user gets one consistent answer.

## 5. Failure detection, election, takeover and rejoin

**Who serves.** A node that does not see a majority of the configured nodes answers
`no_majority` to everything, reads and the partition map included.

**Who decides.** Only the coordinator changes the partition map. A new map needs a higher epoch
and a majority of nodes that accept it (`fairslot_map:publish/1`), so two coordinators cannot
both succeed. When the coordinator is gone, a **bully election** runs: a node asks the nodes
before it in the `nodes` list and wins if none answers. The old coordinator does not take the
job back when it returns.

**Roles follow the map.** A partition process reads its role from the map at every message, so
there is no moment at which it acts on an old one. A backup that becomes primary re-arms every
timer from the replicated deadlines (passed ones fire at once), resends pending refunds and
asks the coordinator about prepared bundles.

**Layout.** Each partition is `#{primary, backup, joining}`:

- `backup` has every write the primary acknowledged. Only it may take over.
- `joining` is receiving the state. It becomes the backup when the primary says it has
  everything.

| Situation | What the coordinator does |
|---|---|
| Primary down | The backup takes over, another node joins. |
| Backup down | Another node joins. Writes wait until it has the state (milliseconds). |
| A node is back | It joins its own partitions, becomes their backup, then primary again: state transfer first, then rebalancing to the initial layout. |

Why `joining` exists: an earlier version named the new backup right away. In a test with real
bookings and a second failure just after the first, that node took over a partition it had
not received yet, and bookings were lost.

**A restarted node** starts empty and adopts the newest map before it does anything, so it
cannot act on the initial layout and book slots that are already taken.

**Detection time.** A crash closes the connections and is seen at once. A silent failure (a
firewall, a frozen machine) is seen after `net_ticktime` (8 s in `backend/run.sh`). Until
then, writes that need the silent node are refused. OTP's `prevent_overlapping_partitions` must
be **off**, as in `backend/run.sh`: it cuts healthy links too when one breaks, so one isolated
node would leave all three without a majority.

## 6. 2PC participant

This answers the open questions of [2pc-protocol.md](2pc-protocol.md):

- **The gateway dispatches `fs_2pc`.** It splits a `prepare` over the local partitions,
  including `{quota, H}` for the user's shard, and votes once for the node. If any partition
  says no, it aborts the ones that said yes before voting no. It sends `commit` / `abort` to
  every local primary (idempotent; a partition that prepared nothing returns `#{}`) and acks
  once with the merged booking IDs. If a partition does not answer, the gateway sends no ack
  and the coordinator resends.
- A prepared hold is a slot in state `prepared`. It never expires, and it is replicated
  before the `yes`. After `query_after_ms` (10 s) the partition sends
  `{fs_2pc, query, …}` to the coordinator in the current map, and keeps asking.
- Epoch fencing applies only to `prepare` (`{no, stale_epoch}`). Decisions are always
  applied: they come from the decision log.
- An `abort` for an unknown transaction leaves a marker, so a `prepare` that arrives after it is
  refused instead of holding the slot for nobody.
- Tested: a participant node dies after voting yes; its backup takes the prepared hold
  over, asks the coordinator and commits (`fairslot_cluster_dist_tests`).

## 6b. Booking history to SQL (week 4)

The proposal keeps booking history in the web tier's SQL database, written asynchronously.
The database (H2 locally, MySQL on the web VM) is reachable only through the web tier's JDBC
layer, and OTP has no SQL driver. So the back-end **ships** the history and the web tier
**writes** it. The format is in contract §5b.

- `fairslot_resources` queues `{BookingId, Status} => Record` in the replicated `history`
  table on every booking status change: `booked` (confirm, accepted offer, bundle commit),
  `checked_in`, `cancelled`, `no_show`. The record goes into the same write batch as the
  change, so it reaches the backup before the user's reply, and a takeover keeps it.
- The primary flushes the table every `history_flush_ms` (1 s), at most `history_batch` (200)
  records per message. It sends to the `history` mailbox of every web node and deletes what
  is acked. Records unacked after `history_retry_ms` (5 s) are sent again. Holds and offers
  that never became bookings leave no history.
- Web side: `JInterfaceBackend` registers the `history` mailbox and hands each batch to
  `HistoryDao.record` on its own thread. It acks only after the batch is written.
  `GET /api/history` reads it back.
- Tested in `fairslot_backend_tests` (every status, resend after a lost batch, bundles,
  no-shows), in `fairslot_cluster_dist_tests` (history queued on a node that dies is
  delivered by its backup), and end to end in `BackendHistoryIntegrationTest` (real Erlang
  node → JInterface → H2) plus `HistoryDaoTest`.

## 7. For the message contract (next version)

- New transient error `unavailable` (the user's quota shard could not be reached). The web
  tier already maps it to 503 and may resend with the same request ID.
- A bundle can fail with `{not_found, ResId}` or `{bad_request, Text}`, besides
  `{slot_taken, ResId}` and `quota_exceeded`.
- IDs contain `@` (`h-17@rooms-B1`). They are fine in URL paths, but the web tier must not
  build or parse them.
- `{partition_map}` also lists the quota shards under `partitions`.

## 8. Known limits

- Stored results (request IDs) are kept forever. That is fine for a demo; add expiry if the
  nodes run for weeks.
- If the primary dies after reserving quota but before replicating the hold, and the web tier
  never resends, that hour stays counted until the week ends.
- Events are best effort (sent to the configured, learned and hidden nodes). Browsers
  re-fetch on reconnect.
- With three nodes and two copies, one failure at a time is survived. If a primary **and** its
  backup are lost before a third node has the state, the partition restarts empty, and the log
  says so.
- State is in memory only: stopping all the nodes loses the live bookings. `booking_history`
  stays in SQL.
- The history queue grows while no web node is up (bounded only by the bookings made
  meanwhile). `booking_history` lags the back-end by about a second.
