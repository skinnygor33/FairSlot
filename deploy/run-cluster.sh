#!/usr/bin/env bash
# The whole system on one machine: three Erlang nodes and the web tier, plus the failures of
# demo 5. See deploy/README.md.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="$ROOT/deploy/logs"
PID_DIR="$ROOT/deploy/pids"
HOST="${FAIRSLOT_HOST:-localhost}"
COOKIE="${FAIRSLOT_COOKIE:-fairslot-dev}"
NODES="fairslot_a@$HOST,fairslot_b@$HOST,fairslot_c@$HOST"
ERL_NODES="['$(echo "$NODES" | sed "s/,/','/g")']"

mkdir -p "$LOG_DIR" "$PID_DIR"

start_node() {
    echo "Starting Erlang node fairslot_$1@$HOST..."
    FAIRSLOT_NODES="$NODES" FAIRSLOT_COOKIE="$COOKIE" FAIRSLOT_SKIP_COMPILE=1 \
        "$ROOT/backend/run.sh" "$1" >"$LOG_DIR/node_$1.log" 2>&1 &
    echo $! >"$PID_DIR/node_$1.pid"
}

start_cluster() {
    echo "Compiling Erlang backend..."
    (cd "$ROOT/backend" && rebar3 compile >/dev/null)
    for L in a b c; do start_node "$L"; done

    sleep 2
    echo "Starting Java web tier on http://localhost:8080 ..."
    (
        cd "$ROOT/web"
        export FAIRSLOT_BACKEND=jinterface
        export FAIRSLOT_ERLANG_NODES="$NODES"
        export FAIRSLOT_COOKIE="$COOKIE"
        export FAIRSLOT_WEB_NODE="${FAIRSLOT_WEB_NODE:-fairslot_web@${HOST}}"
        exec ./mvnw jetty:run
    ) >"$LOG_DIR/web.log" 2>&1 &
    echo $! >"$PID_DIR/web.pid"

    for _ in $(seq 1 60); do
        if curl -sf http://localhost:8080/ >/dev/null 2>&1; then
            echo "4-node cluster is UP! Logs in $LOG_DIR"
            return 0
        fi
        sleep 1
    done
    echo "The web tier did not start: see $LOG_DIR/web.log" >&2
    return 1
}

stop_cluster() {
    for f in "$PID_DIR"/*.pid; do
        [ -f "$f" ] || continue
        PID=$(cat "$f")
        # only if it is still ours: after a reboot the number may belong to something else
        case "$(ps -o command= -p "$PID" 2>/dev/null || true)" in
            *fairslot*|*FairSlot*|*jetty:run*) kill "$PID" 2>/dev/null || true ;;
            *) rm -f "$f" ;;
        esac
    done
    # A new cluster must not meet the nodes of the old one.
    for f in "$PID_DIR"/*.pid; do
        [ -f "$f" ] || continue
        for _ in $(seq 1 50); do kill -0 "$(cat "$f")" 2>/dev/null || break; sleep 0.2; done
        rm -f "$f"
    done
    echo "Stopped the local FairSlot cluster."
}

# Crash, not a clean stop.
crash() {
    kill -9 "$(cat "$PID_DIR/node_$1.pid")"
    echo "Killed fairslot_$1."
}

# Runs an Erlang expression in a short-lived hidden node.
ctl() {
    local name=-sname
    case "$HOST" in *.*) name=-name ;; esac
    erl "$name" "fairslot_ctl_$$@$HOST" -hidden -setcookie "$COOKIE" -noinput -eval "$1, halt()."
}

# Cuts (or restores) the links between one node and the other two, while the web tier still
# reaches all three: Erlang nodes refuse to connect when their cookies for each other differ.
# On the VMs use a firewall rule instead (deploy/README.md).
links() {
    local here there
    if [ "$1" = cut ]; then here=cut_here; there=cut_there; else here="$COOKIE"; there="$COOKIE"; fi
    ctl "Node = 'fairslot_$2@$HOST',
         [begin
              true = rpc:call(Node, erlang, set_cookie, [N, '$here']),
              true = rpc:call(N, erlang, set_cookie, [Node, '$there']),
              '$1' =:= cut andalso rpc:call(Node, erlang, disconnect_node, [N])
          end || N <- $ERL_NODES, N =/= Node]"
    echo "Links of fairslot_$2: $1."
}

# The partition map as every node sees it.
status() {
    ctl "[case rpc:call(N, fairslot_map, get, [], 3000) of
              #{epoch := E, coordinator := C, partitions := Ps} ->
                  io:format(\"~p: epoch ~p, coordinator ~p, majority ~p~n\",
                            [N, E, C, rpc:call(N, fairslot_map, has_majority, [])]),
                  [io:format(\"    ~-10s primary ~p, backup ~p~n\", [P, Pr, B])
                   || {P, #{primary := Pr, backup := B}} <- lists:sort(maps:to_list(Ps))];
              _ -> io:format(\"~p: down~n\", [N])
          end || N <- $ERL_NODES]"
}

# $1 crash | isolate: what happens to fairslot_a, the coordinator and primary of rooms-B1
demo5() {
    stop_cluster
    start_cluster
    STATUS=0
    FAIRSLOT_KILL_CMD="'$ROOT/deploy/run-cluster.sh' $1 a" java "$ROOT/demo/Demo5Failover.java" || STATUS=$?
    if [ "$STATUS" -eq 0 ]; then
        echo
        echo "Now fairslot_a comes back: it gets the state first, then its partitions."
        if [ "$1" = crash ]; then start_node a; else links restore a; fi
        sleep 8
        status
    fi
    stop_cluster
    exit "$STATUS"
}

case "${1:-start} ${2:-}" in
    "start ")            stop_cluster; start_cluster ;;
    "stop ")             stop_cluster ;;
    "status ")           status ;;
    "crash "[abc])       crash "$2" ;;
    "restart "[abc])     start_node "$2" ;;
    "isolate "[abc])     links cut "$2" ;;
    "heal "[abc])        links restore "$2" ;;
    "demo5 ")            demo5 crash ;;
    "demo5-isolate ")    demo5 isolate ;;
    *)
        echo "Usage: $0 start | stop | status | demo5 | demo5-isolate"
        echo "       $0 crash | restart | isolate | heal  a|b|c"
        exit 1
        ;;
esac
