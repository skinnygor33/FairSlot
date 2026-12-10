# Erlang back-end: design notes (Macarena, weeks 1–3)

> **Status: v0.2, 10 Dec 2026.** Weeks 1–4 (v0.2 adds §6b, booking history). For review by
> Roger and Ahmad.
> The web tier still codes only against [message-contract.md](message-contract.md); §7 lists
> what this back-end adds to it.

## 1. Processes on a node

| Process | Module | What it does |
|---|---|---|
| `fairslot_gateway` | `fairslot_gateway` | Entry point for the web tier and for 2PC. Routes, never executes. |
| `fairslot_p_<partition>` | `fairslot_partition` | One per partition the node is primary **or backup** of. |
| `fairslot_map` | `fairslot_map` | This node's copy of the partition map (ETS for reads). |
| `fairslot_failover` | `fairslot_failover` | Minimal takeover trigger on `nodedown` (placeholder for Ahmad's detector). |
| `fairslot_coordinator`, `fairslot_decision_log` | Roger's | Only on the coordinator node. |

The booking rules are pure functions: `fairslot_resources` (holds, bookings, waitlist,
check-in, 2PC participant) and `fairslot_quota` (weekly counter). They change state only
through `fairslot_store`, which records every write. That is what gets replicated.

One process per **partition**, not per resource: a bundle's items in one partition are
prepared atomically, there is one ordered replication stream per partition, and the state is
still kept per resource inside it.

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
| Waitlist | Only on a taken slot (`slot_free` otherwise). A freed slot goes to the first user as a 10-min offer. Decline and expiry pass it on. With nobody left, `slot_freed`. |
| Check-in | Opens 15 min before the start and closes 15 min after it (or 15 min after booking, for a slot that already started). A missed check-in means `checkin_missed`, and the slot goes to the waitlist while part of the hour is left (contract v0.3). |
| Duplicates | Every non-read result, errors included, is stored under its request ID and replayed on a resend. Transient errors (`unavailable`, `stale_epoch`) are not stored, so the resend runs again. |

Defaults are in `fairslot_config` and can be overridden through the app environment
(the tests shorten every timer that way).

## 4. Replication (primary-backup)

The format the roadmap asks us to agree on Monday:

```erlang
%% primary -> {fairslot_p_<Partition>, BackupNode}, gen_server:call, timeout 1.5 s
{repl, Epoch, Seq, Writes}        %% Writes :: [{put, Table, Key, Value} | {del, Table, Key}]
    -> ok | {error, need_snapshot} | {error, stale_epoch}
{snapshot, Epoch, Seq, Tables}    %% whole state, when the backup is behind or new
    -> ok | {error, stale_epoch}
get_snapshot                      %% a restarted primary process reloads from its backup
    -> {Seq, Tables}
```

- `Seq` counts write batches. A backup applies batch `Seq` only after `Seq-1`. Otherwise it
  answers `need_snapshot` and the primary sends the whole state.
- **A request's writes are replicated before the reply.** The writes include the slot, the
  stored result under the request ID, quota reservations, pending refunds and every
  deadline. So a confirmed booking, its request ID and its timers are on both nodes before
  the user sees "booked". This covers what the roadmap lists as quotas, timers and request
  IDs.
- If the backup does not answer (timeout or node down), the primary drops it and keeps
  serving alone. Backup reassignment brings a new one; it gets a snapshot on the next write.

## 5. Takeover

`fairslot_failover` reacts to `nodedown`. If this node still sees a majority of the configured
nodes, it takes over every partition it is backup of:

1. `fairslot_partition:promote(Part, NewEpoch)`: the backup becomes primary and **re-arms
   every timer** from the replicated deadlines. Deadlines that already passed fire at once.
   It also resends pending refunds and asks the coordinator about prepared bundles.
2. `fairslot_map:broadcast(NewMap)`: the epoch goes up by 1 and the new map goes to every
   node. Each node pushes `partition_moved #{epoch, partition, node}` to the web tier, which
   resends its pending requests with the same request IDs (contract v0.3). Those either get
   the stored result or run once.

**Left for Ahmad** (the seams are `promote/2`, `set_backup/2`, `fairslot_map:broadcast/1`):
a real failure detector and majority rule, the bully election, moving the coordinator
(`coordinator` in the map, starting `fairslot_coordinator` there and calling
`fairslot_coordinator:recover/0`), and backup reassignment and rejoin. A rejoining node needs
only `set_backup(Part, Node)` on the primary, because the snapshot path already exists.

*Update 10 Dec:* Ahmad's `fairslot_failover` now also elects a new coordinator (the lowest
surviving node) when the coordinator dies, starts it there, and gives promoted partitions a
surviving node as their new backup.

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
- Deadlines are wall-clock times, so they move with clock skew between nodes. That is
  Ahmad's clock-skew check.
- The history queue grows while no web node is up (bounded only by the bookings made
  meanwhile). `booking_history` lags the back-end by about a second.
