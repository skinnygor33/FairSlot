#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="$ROOT/deploy/logs"
PID_DIR="$ROOT/deploy/pids"
HOST="${FAIRSLOT_HOST:-localhost}"
COOKIE="${FAIRSLOT_COOKIE:-fairslot-dev}"
PORT_MIN="${FAIRSLOT_DIST_PORT_MIN:-9100}"
PORT_MAX="${FAIRSLOT_DIST_PORT_MAX:-9110}"

mkdir -p "$LOG_DIR" "$PID_DIR"

start_cluster() {
    echo "Compiling Erlang backend..."
    (cd "$ROOT/backend" && rebar3 compile >/dev/null)

    NODES="'fairslot_a@${HOST}','fairslot_b@${HOST}','fairslot_c@${HOST}'"
    for L in a b c; do
        echo "Starting Erlang node fairslot_${L}@${HOST}..."
        (
            cd "$ROOT/backend"
            exec erl -sname "fairslot_${L}@${HOST}" \
                -setcookie "$COOKIE" \
                -kernel inet_dist_listen_min "$PORT_MIN" inet_dist_listen_max "$PORT_MAX" \
                -noinput \
                -pa _build/default/lib/fairslot/ebin \
                -fairslot nodes "[$NODES]" \
                -eval '{ok, _} = application:ensure_all_started(fairslot), io:format("fairslot: ~p up, partitions ~p~n", [node(), fairslot_map:local_primaries()]).'
        ) >"$LOG_DIR/node_${L}.log" 2>&1 &
        echo $! >"$PID_DIR/node_${L}.pid"
    done

    sleep 2
    echo "Starting Java web tier on http://localhost:8080 ..."
    (
        cd "$ROOT/web"
        export FAIRSLOT_BACKEND=jinterface
        export FAIRSLOT_ERLANG_NODES="fairslot_a@${HOST},fairslot_b@${HOST},fairslot_c@${HOST}"
        export FAIRSLOT_COOKIE="$COOKIE"
    export FAIRSLOT_WEB_NODE="${FAIRSLOT_WEB_NODE:-fairslot_web@${HOST}}"
        if /usr/libexec/java_home -v 21 >/dev/null 2>&1; then
            export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
        fi
        exec ./mvnw -Dmaven.compiler.release=21 jetty:run
    ) >"$LOG_DIR/web.log" 2>&1 &
    echo $! >"$PID_DIR/web.pid"

    echo "Waiting for http://localhost:8080 ..."
    for _ in $(seq 1 30); do
        if curl -sf http://localhost:8080/api/health >/dev/null 2>&1 || curl -sf http://localhost:8080/ >/dev/null 2>&1; then
            echo "4-node cluster is UP! Logs in $LOG_DIR"
            return 0
        fi
        sleep 1
    done
    echo "Web tier started (check $LOG_DIR/web.log)."
}

stop_cluster() {
    for f in "$PID_DIR"/*.pid; do
        [ -f "$f" ] || continue
        PID=$(cat "$f")
        kill "$PID" 2>/dev/null || true
        rm -f "$f"
    done
    pkill -f "fairslot_[abc]@" 2>/dev/null || true
    echo "Stopped all local FairSlot cluster processes."
}

case "${1:-start}" in
    start)
        stop_cluster
        start_cluster
        ;;
    stop)
        stop_cluster
        ;;
    demo5)
        stop_cluster
        start_cluster
        export FAIRSLOT_KILL_CMD="kill -9 \$(cat $PID_DIR/node_a.pid)"
        java "$ROOT/demo/Demo5Failover.java"
        STATUS=$?
        stop_cluster
        exit $STATUS
        ;;
    *)
        echo "Usage: $0 {start|stop|demo5}"
        exit 1
        ;;
esac
