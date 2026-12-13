# FairSlot back-end (Erlang)

Standard rebar3 layout: modules in `src/`, EUnit tests in `test/`. Design notes, replication
and failover: [`docs/backend-design.md`](../docs/backend-design.md).

```sh
cd backend
rebar3 compile
rebar3 eunit        # includes tests that start extra Erlang nodes with OTP's `peer`
```

Get rebar3 (3.28+ for OTP 29) from <https://github.com/erlang/rebar3/releases>; on Windows,
run it as `escript rebar3 ...` or through a one-line `rebar3.cmd` wrapper.

## Running nodes

```sh
backend/run.sh            # fairslot_a alone, owns every partition (week 1 setup)
backend/run.sh a 3        # a 3-node cluster: run a, b and c in three terminals
backend/run.sh b 3
backend/run.sh c 3
```

Then point the web tier at it:
`cd web && FAIRSLOT_BACKEND=jinterface FAIRSLOT_ERLANG_NODES=fairslot_a@<host> ./mvnw jetty:run`.
If your host name does not resolve (e.g. `Mac` on macOS), set `FAIRSLOT_HOST=localhost`
for the nodes and use `fairslot_a@localhost` on the web side. Kill one node to see the failover, and
start it again to see it rejoin. For the whole system with one command, and for the VMs, see
[`deploy/README.md`](../deploy/README.md).

All settings (hold length, quota, timers, `nodes`, `web_nodes`, …) are in
`src/fairslot_config.erl` and can be overridden with `-fairslot Key Value`.

## Who owns what

| Module | Owner | What |
|---|---|---|
| `fairslot_resources` | Macarena | Holds, bookings, waitlist and offers, check-in / no-show, 2PC participant rules |
| `fairslot_quota` | Macarena | Weekly quota counter with idempotent reservations |
| `fairslot_partition` | Macarena | Partition process: request-ID dedup, timers, primary-backup replication, takeover |
| `fairslot_gateway` | Macarena | `fairslot_gateway`: routing, forwarding, 2PC fan-out to local partitions |
| `fairslot_map`, `fairslot_config`, `fairslot_store`, `fairslot_events` | Macarena | Partition map, layout and policy defaults, write-recording store, event push |
| `fairslot_failover` | Ahmad, reworked by Macarena | Failure detection, majority rule, bully election, takeover, rejoin and rebalancing |
| `fairslot_role_sup`, `fairslot_routes` | Macarena | Supervisor of the partitions and the coordinator; where 2PC participants live in the current map |
| `fairslot_coordinator` | Roger | 2PC coordinator for bundle bookings ([protocol](../docs/2pc-protocol.md)) |
| `fairslot_decision_log` | Roger, replication by Macarena | Coordinator decision log, on a majority of the nodes before any decision is sent |

The web tier talks to this back-end only through the messages in
[`docs/message-contract.md`](../docs/message-contract.md). Each node registers
`fairslot_gateway` to receive requests from the web tier; the same gateway receives the
`fs_2pc` messages of [`docs/2pc-protocol.md`](../docs/2pc-protocol.md).

## Tests

| Module | What |
|---|---|
| `fairslot_backend_tests` | One node: every policy, contention, quota under concurrency, duplicates, bundles through the real coordinator, the 2PC participant, booking history to the web tier |
| `fairslot_cluster_dist_tests` | Three nodes: routing, forwarding, cross-node bundle, replication, kill a primary (booking, request ID, timers, waitlist, quota and queued history survive), participant crash mid-bundle |
| `fairslot_fault_dist_tests` | Three nodes: crash, rejoin and second crash, an isolated node, a backup that hangs, the coordinator dying before and after deciding a bundle, a deposed coordinator, racing bundles |
| `fairslot_coordinator_tests`, `fairslot_coordinator_dist_tests` | Roger's coordinator against `test/fake_participant.erl` |
