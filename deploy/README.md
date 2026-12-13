# Running FairSlot

Four processes: three Erlang nodes (`fairslot_a`, `_b`, `_c`) and the web tier.

## 1. On one machine

```sh
deploy/run-cluster.sh start            # everything; UI on http://localhost:8080
deploy/run-cluster.sh status           # partition map and coordinator, as each node sees them
deploy/run-cluster.sh crash a          # kill -9
deploy/run-cluster.sh restart a        # it rejoins, gets the state, then its partitions
deploy/run-cluster.sh isolate c        # cut its links to the other two; the web tier still reaches it
deploy/run-cluster.sh heal c
deploy/run-cluster.sh stop
```

Demo 5 starts its own cluster and stops it at the end:

```sh
deploy/run-cluster.sh demo5            # fairslot_a (the coordinator) crashes, then rejoins
deploy/run-cluster.sh demo5-isolate    # fairslot_a is cut off, stops serving, then rejoins
```

Logs are in `deploy/logs/`. Cause one failure at a time, and wait until `status` shows every
partition with a live primary and backup before the next one: with two copies of each
partition, losing both at once loses its bookings.

## 2. On four VMs

> Checked so far on one machine with `name@IP` node names. Not yet run on the real VMs.

Needed: Erlang/OTP 29 and rebar3 on the three back-end VMs; a JDK 17+, Erlang/OTP 29 (for EPMD
and to build JInterface) and MySQL on the web VM; the clocks synchronized (NTP).

Ports: 4369 (EPMD) and 9100–9110 (Erlang) **between the four VMs only**, since the cookie is the
only protection there; 8080 for the users.

On all four (example addresses):

```sh
export FAIRSLOT_NODES=fairslot_a@10.0.0.1,fairslot_b@10.0.0.2,fairslot_c@10.0.0.3
export FAIRSLOT_COOKIE=...             # one long random value for all, never committed
```

On each back-end VM, with its own letter:

```sh
backend/run.sh a                       # b on 10.0.0.2, c on 10.0.0.3
```

On the web VM:

```sh
export FAIRSLOT_BACKEND=jinterface
export FAIRSLOT_ERLANG_NODES=$FAIRSLOT_NODES
export FAIRSLOT_WEB_NODE=fairslot_web@10.0.0.4
export FAIRSLOT_DB_URL=jdbc:mysql://localhost:3306/fairslot FAIRSLOT_DB_USER=... FAIRSLOT_DB_PASSWORD=...
export FAIRSLOT_DB_SEED_USERS=true     # the demo accounts, on an empty database
epmd -daemon
cd web && ./mvnw jetty:run             # or deploy target/fairslot.war on Tomcat
```

Isolating a node there, here `fairslot_a`, as root on its own VM:

```sh
for ip in 10.0.0.2 10.0.0.3; do iptables -A INPUT -s $ip -j DROP; iptables -A OUTPUT -d $ip -j DROP; done
```

Heal it with the same commands and `-D` instead of `-A`. Unlike a crash, a firewall is silent:
the nodes notice after 6 to 10 seconds (`FAIRSLOT_NET_TICKTIME`, 8 by default). Until then,
bookings that need the isolated node are refused, and then its partitions move.

Demo 5 from any machine that can reach them; the command is what breaks the node:

```sh
FAIRSLOT_KILL_CMD="ssh vm-a pkill -9 beam.smp" java demo/Demo5Failover.java http://10.0.0.4:8080 room:B1-101 equip:proj-01
```
